#!/usr/bin/env python3
import socket
import time
import os
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS

# ==========================
# UDP SERVER CONFIG
# ==========================
BIND_IP   = "192.168.70.135"
BIND_PORT = 5005

# ==========================
# INFLUXDB CONFIG
# ==========================
INFLUX_URL    = os.getenv("INFLUX_URL", "http://localhost:8086")
INFLUX_TOKEN  = os.getenv("INFLUX_TOKEN")
INFLUX_ORG    = os.getenv("INFLUX_ORG")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "udp_metrics")

client = InfluxDBClient(
    url=INFLUX_URL,
    token=INFLUX_TOKEN,
    org=INFLUX_ORG
)

write_api = client.write_api(write_options=SYNCHRONOUS)

# ==========================
# UDP SOCKET
# ==========================
sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.bind((BIND_IP, BIND_PORT))
print(f"[UDP-SERVER] Listening on {BIND_IP}:{BIND_PORT}", flush=True)

count = 0
start = time.time()

try:
    while True:
        data, addr = sock.recvfrom(65535)
        count += 1

        if count % 100 == 0:
            dur = time.time() - start
            src_ip, src_port = addr

            # ---- CONSOLE PRINT ----
            print(
                f"[UDP-SERVER] {count} packets (last from {addr}) in {dur:.2f}s",
                flush=True
            )

            # ---- INFLUXDB WRITE ----
            point = (
                Point("udp_server")
                .tag("src_ip", src_ip)
                .tag("src_port", src_port)
                .field("packet_count", count)
                .field("duration", dur)
            )

            write_api.write(
                bucket=INFLUX_BUCKET,
                org=INFLUX_ORG,
                record=point
            )

except KeyboardInterrupt:
    pass
finally:
    dur = time.time() - start
    print(f"[UDP-SERVER] Total {count} packets in {dur:.2f}s", flush=True)
    client.close()
