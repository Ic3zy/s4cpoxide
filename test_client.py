import s4cpoxide
import threading
import time
import json


def polling_loop(engine):
    while True:
        try:
            event = engine.poll_events()

            if event["type"] == "connected":
                print(f"\n[SİSTEM] Sunucuya bağlanıldı!")

            elif event["type"] == "data":
                payload = event["payload"]
                print(f"\n[GELEN MESAJ] {payload.decode('latin1', errors='ignore')}")
                jsons = json.loads(payload.decode("latin1", errors="ignore"))
                pat = jsons.get("pattern")
                print(time.time() - pat.get("times"))
                print(">> ", end="", flush=True)  

            elif event["type"] == "disconnected":
                print(f"\n[SİSTEM] Sunucu bağlantıyı kesti.")
                break

            elif event["type"] == "error":
                print(f"\n[HATA] {event['msg']}")
                break

        except Exception as e:
            print(f"\n[Kritik Hata] {e}")
            break


def main():
    peer, engine = s4cpoxide.start_client("127.0.0.1:33679")

    t = threading.Thread(target=polling_loop, args=(engine,), daemon=True)
    t.start()

    time.sleep(0.5)

    while True:
        try:
            msg = input(">> ")
            if msg.strip() == "":
                continue
            if msg.lower() == "q":
                break

            auth = {
                "type": "auth",
                "account_name": "laptop",
                "reconnect": False,
            }
            peer.send(json.dumps(auth).encode("latin1"))

        except KeyboardInterrupt:
            break


if __name__ == "__main__":
    main()
