use crossbeam_channel::{unbounded, Receiver, Sender};
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};
use std::thread;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Builder;

// ---------------------------------------------------------------------------
// TYPES & ENUMS
// ---------------------------------------------------------------------------

pub enum NetworkEvent {
    Connected { peer_id: u64, tx: tokio::sync::mpsc::Sender<Vec<u8>> },
    Data { peer_id: u64, tx: tokio::sync::mpsc::Sender<Vec<u8>>, data: Vec<u8> },
    Disconnected { peer_id: u64 },
    Error { peer_id: u64, msg: String },
}

#[pyclass]
pub struct Peer {
    peer_id: u64,
    tx: tokio::sync::mpsc::Sender<Vec<u8>>,
}

#[pymethods]
impl Peer {
    fn get_id(&self) -> u64 {
        self.peer_id
    }

    fn send(&self, py: Python, data: &[u8]) -> PyResult<()> {
        let data_vec = data.to_vec();
        let tx = self.tx.clone();
        
        py.allow_threads(move || {
            if tx.blocking_send(data_vec).is_err() {
                return Err(PyRuntimeError::new_err("Failed to send data: peer disconnected"));
            }
            Ok(())
        })
    }
}

// ---------------------------------------------------------------------------
// ENGINE STATE
// ---------------------------------------------------------------------------

#[pyclass]
pub struct NetworkEngine {
    event_rx: Receiver<NetworkEvent>,
}

#[pymethods]
impl NetworkEngine {
    fn poll_events(&self, py: Python) -> PyResult<Option<PyObject>> {
        let event = py.allow_threads(|| {
            self.event_rx.recv()
        });

        match event {
            Ok(NetworkEvent::Connected { peer_id, tx }) => {
                let dict = PyDict::new_bound(py);
                dict.set_item("type", "connected")?;
                dict.set_item("peer_id", peer_id)?;
                
                let peer = Py::new(py, Peer { peer_id, tx })?;
                dict.set_item("peer", peer)?;
                
                Ok(Some(dict.into()))
            }
            Ok(NetworkEvent::Data { peer_id, tx, data }) => {
                let dict = PyDict::new_bound(py);
                dict.set_item("type", "data")?;
                dict.set_item("peer_id", peer_id)?;
                
                let peer = Py::new(py, Peer { peer_id, tx })?;
                dict.set_item("peer", peer)?;
                
                let py_bytes = PyBytes::new_bound(py, &data);
                dict.set_item("payload", py_bytes)?;
                Ok(Some(dict.into()))
            }
            Ok(NetworkEvent::Disconnected { peer_id }) => {
                let dict = PyDict::new_bound(py);
                dict.set_item("type", "disconnected")?;
                dict.set_item("peer_id", peer_id)?;
                Ok(Some(dict.into()))
            }
            Ok(NetworkEvent::Error { peer_id, msg }) => {
                let dict = PyDict::new_bound(py);
                dict.set_item("type", "error")?;
                dict.set_item("peer_id", peer_id)?;
                dict.set_item("msg", msg)?;
                Ok(Some(dict.into()))
            }
            Err(_) => {
                // Producer loop çöktü veya kapandı
                Err(PyRuntimeError::new_err("Event channel disconnected"))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// ASYNC WORKERS
// ---------------------------------------------------------------------------

async fn handle_connection(
    socket: TcpStream,
    peer_id: u64,
    event_tx: Sender<NetworkEvent>,
    mut write_rx: tokio::sync::mpsc::Receiver<Vec<u8>>,
    write_tx: tokio::sync::mpsc::Sender<Vec<u8>>,
) {
    let _ = event_tx.send(NetworkEvent::Connected { peer_id, tx: write_tx.clone() });

    let (mut read_half, mut write_half) = socket.into_split();
    let event_tx_clone = event_tx.clone();
    let write_tx_clone = write_tx.clone();
    
    let reader_task = tokio::spawn(async move {
        loop {
            let mut len_buf = [0u8; 4];
            match read_half.read_exact(&mut len_buf).await {
                Ok(_) => {
                    let length = u32::from_be_bytes(len_buf) as usize;
                    if length > 1024 * 1024 * 64 {
                        let _ = event_tx_clone.send(NetworkEvent::Error { 
                            peer_id, 
                            msg: "Payload too large".to_string() 
                        });
                        break;
                    }
                    
                    let mut payload = vec![0u8; length];
                    if let Err(e) = read_half.read_exact(&mut payload).await {
                        let _ = event_tx_clone.send(NetworkEvent::Error { 
                            peer_id, 
                            msg: format!("Read payload error: {}", e) 
                        });
                        break;
                    }
                    
                    if event_tx_clone.send(NetworkEvent::Data { peer_id, tx: write_tx_clone.clone(), data: payload }).is_err() {
                        break;
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    break;
                }
                Err(e) => {
                    let _ = event_tx_clone.send(NetworkEvent::Error { 
                        peer_id, 
                        msg: format!("Read header error: {}", e) 
                    });
                    break;
                }
            }
        }
    });

    let writer_task = tokio::spawn(async move {
        while let Some(data) = write_rx.recv().await {
            let length = data.len() as u32;
            let len_bytes = length.to_be_bytes();
            
            if write_half.write_all(&len_bytes).await.is_err() {
                break;
            }
            if write_half.write_all(&data).await.is_err() {
                break;
            }
            if write_half.flush().await.is_err() {
                break;
            }
        }
    });

    tokio::select! {
        _ = reader_task => {}
        _ = writer_task => {}
    };

    let _ = event_tx.send(NetworkEvent::Disconnected { peer_id });
}

// ---------------------------------------------------------------------------
// PYTHON API
// ---------------------------------------------------------------------------

#[pyfunction]
pub fn start_client(addr: String) -> PyResult<(Peer, NetworkEngine)> {
    let (event_tx, event_rx) = unbounded();
    let (write_tx, write_rx) = tokio::sync::mpsc::channel(1024);
    let peer_id = 1;

    let engine = NetworkEngine { event_rx };
    let peer = Peer { peer_id, tx: write_tx.clone() };

    let event_tx_clone = event_tx.clone();

    thread::spawn(move || {
        let rt = Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("Failed to create Tokio runtime");

        rt.block_on(async move {
            match TcpStream::connect(&addr).await {
                Ok(stream) => {
                    let _ = stream.set_nodelay(true);
                    handle_connection(stream, peer_id, event_tx_clone, write_rx, write_tx).await;
                }
                Err(e) => {
                    let _ = event_tx_clone.send(NetworkEvent::Error { 
                        peer_id, 
                        msg: format!("Connection failed: {}", e) 
                    });
                }
            }
        });
    });

    Ok((peer, engine))
}

#[pyfunction]
pub fn start_server(addr: String) -> PyResult<NetworkEngine> {
    let (event_tx, event_rx) = unbounded();
    let engine = NetworkEngine { event_rx };

    let event_tx_clone = event_tx.clone();

    thread::spawn(move || {
        let rt = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("Failed to create Tokio runtime");

        rt.block_on(async move {
            let listener = match TcpListener::bind(&addr).await {
                Ok(l) => l,
                Err(e) => {
                    let _ = event_tx_clone.send(NetworkEvent::Error { 
                        peer_id: 0, 
                        msg: format!("Failed to bind to {}: {}", addr, e) 
                    });
                    return;
                }
            };

            let mut next_peer_id = 1;

            loop {
                match listener.accept().await {
                    Ok((stream, _)) => {
                        let _ = stream.set_nodelay(true);
                        let peer_id = next_peer_id;
                        next_peer_id += 1;
                        let tx = event_tx_clone.clone();
                        let (write_tx, write_rx) = tokio::sync::mpsc::channel(1024);
                        
                        tokio::spawn(async move {
                            handle_connection(stream, peer_id, tx, write_rx, write_tx).await;
                        });
                    }
                    Err(e) => {
                        let _ = event_tx_clone.send(NetworkEvent::Error { 
                            peer_id: 0, 
                            msg: format!("Accept failed: {}", e) 
                        });
                    }
                }
            }
        });
    });

    Ok(engine)
}

#[pymodule]
fn s4cpoxide(_py: Python, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Peer>()?;
    m.add_class::<NetworkEngine>()?;
    m.add_function(wrap_pyfunction!(start_client, m)?)?;
    m.add_function(wrap_pyfunction!(start_server, m)?)?;
    Ok(())
}