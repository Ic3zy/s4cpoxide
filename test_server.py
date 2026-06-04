import s4cpoxide

def main():
    engine = s4cpoxide.start_server("127.0.0.1:9090")
    
    while True:
        try:
            event = engine.poll_events()
            
            if event["type"] == "connected":
                peer = event["peer"]
                print(f"[+] Yeni Bağlantı! Peer ID: {peer.get_id()}")
                peer.send(b"Sunucuya basariyla baglandin!")
                
            elif event["type"] == "data":
                peer = event["peer"]
                payload = event["payload"]
                text = payload.decode('utf-8', errors='ignore')
                print(f"[M] Peer {peer.get_id()} mesaj gönderdi: {text}")
                
                peer.send(f"Sunucudan alindi: {text}".encode('utf-8'))
                
            elif event["type"] == "disconnected":
                print(f"[-] Peer {event['peer_id']} ayrıldı.")
                
            elif event["type"] == "error":
                print(f"[!] HATA (Peer {event['peer_id']}): {event['msg']}")
                
        except KeyboardInterrupt:
            print("\nSunucu kapatılıyor...")
            break
        except Exception as e:
            print(f"[CRASH] Kritik Hata: {e}")
            break

if __name__ == "__main__":
    main()
