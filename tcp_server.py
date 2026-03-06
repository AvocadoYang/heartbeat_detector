from loguru import logger
import socket
import json
import sys
import time
import threading
import reactivex
from reactivex.subject import BehaviorSubject
from reactivex.operators import switch_map, do_action
from reactivex import interval, timer

PORT = 8133

logger.info(f"start heartbeat detect server on {PORT}")

s_c = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s_c.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s_c.bind(("0.0.0.0", PORT))
s_c.listen(1)


def handle_client(client_soc: socket.socket):
    timeout = False
    client_soc.settimeout(1.0)
    cur_heartbeat_count = 0
    last_heartbeat_time = int(time.time() * 1000)

    heartbeat_sub: BehaviorSubject[bool] = BehaviorSubject(True)

    # ================= heartbeat sender =================

    def heartbeat_dealer():
        nonlocal client_soc
        try:
            r_data = {
                "timestamp": int(time.time() * 1000),
                "heartbeat_count": cur_heartbeat_count,
            }

            client_soc.send(json.dumps(r_data).encode("utf-8"))

        except Exception as e:
            logger.warning(f"send heartbeat failed {e}")
            heartbeat_sub.on_next(False)

    def heartbeat_dealer_switch(connected: bool):
        if connected:
            return interval(1.0).pipe(do_action(lambda _: heartbeat_dealer()))
        else:
            return reactivex.empty()

    d = heartbeat_sub.pipe(
        switch_map(lambda connected: heartbeat_dealer_switch(connected))
    ).subscribe()

    # ================= heartbeat watchdog =================

    def heartbeat_watchdog():
        nonlocal last_heartbeat_time
        nonlocal client_soc
        nonlocal timeout

        curr_time = int(time.time() * 1000)
        time_sub = curr_time - last_heartbeat_time

        if time_sub > 2500:
            logger.warning("heartbeat timeout")
            timeout = True
            heartbeat_sub.on_next(False)

    def heartbeat_watchdog_switch(connected: bool):

        if connected:
            nonlocal last_heartbeat_time
            last_heartbeat_time = int(time.time() * 1000)

            return timer(3.0, 3.0).pipe(do_action(lambda _: heartbeat_watchdog()))

        return reactivex.empty()

    w = heartbeat_sub.pipe(
        switch_map(lambda connected: heartbeat_watchdog_switch(connected))
    ).subscribe()

    # ================= receive loop =================

    try:
        while not timeout:
            try:
                data = client_soc.recv(1024)

                if not data:
                    logger.warning("socket close by client")
                    break

                message = data.decode()

                j_data = json.loads(message)

                receive_heartbeat_count = int(j_data["heartbeat_count"])

                cur_heartbeat_count = (
                    0
                    if receive_heartbeat_count + 1 > 9999
                    else receive_heartbeat_count + 1
                )

                last_heartbeat_time = int(time.time() * 1000)
            except socket.timeout as _:
                continue

    except Exception as e:
        logger.warning(f"socket error {e}")

    finally:
        logger.info("client disconnected")

        heartbeat_sub.on_next(False)

        d.dispose()
        w.dispose()

        try:
            client_soc.close()
        except:
            pass


# ================= main loop =================

try:
    while True:
        conn, addr = s_c.accept()

        logger.info(f"connect success by {addr}")

        client_handler = threading.Thread(
            target=handle_client,
            args=(conn,),
            daemon=True,
        )

        client_handler.start()

except KeyboardInterrupt:
    logger.info("檢測到關閉指令，正在釋放資源...")

    s_c.close()

    sys.exit(0)
