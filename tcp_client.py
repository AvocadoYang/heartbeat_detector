import socket
import sys
import signal
import json
import time

HOST = "127.0.0.1"
# PORT = 8532
PORT = 8133

client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)


def graceful_exit(signum, frame):
    print("\n⚠️  捕捉到 Ctrl+C，準備關閉連線...")
    try:
        client_socket.shutdown(socket.SHUT_RDWR)
    except Exception:
        pass
    finally:
        client_socket.close()
        print("🔌  已通知伺服器關閉連線")
        sys.exit(0)


# 捕捉 Ctrl+C (SIGINT)
signal.signal(signal.SIGINT, graceful_exit)

try:
    client_socket.connect((HOST, PORT))
    print(f"成功連線到 {HOST}:{PORT}")

    # message = "Hello from Python TCP Client!"
    # client_socket.sendall(message.encode('utf-8'))
    # print(f"已發送: {message}")

    # data = client_socket.recv(1024)
    # print(f"收到伺服器回覆: {data.decode('utf-8')}")

    # 模擬等待，期間可以按 Ctrl+C
    while True:
        data = client_socket.recv(1024)
        if len(data) == 0:
            client_socket.close()
            print("server closed connection.")
            break
        data = json.loads(data.decode())
        print(data)
        res = {
            "timestamp": time.time(),
            "heartbeat_count": data["heartbeat_count"] + 1
            if data["heartbeat_count"] + 1 <= 9999
            else 0,
        }
        client_socket.sendall(json.dumps(res).encode("utf-8"))


except ConnectionRefusedError:
    print("連線被拒絕，請確認伺服器正在運行。")
except Exception as e:
    print(f"發生錯誤: {e}")
    graceful_exit(None, None)
