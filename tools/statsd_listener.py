"""
Local stand-in for the Datadog Agent's DogStatsD listener.

Listens on UDP 8125 (the port the Agent uses) and writes every metric, event and tag the pipeline
sends to a log file, so you can see exactly what Datadog would receive without an account.
With a real Datadog Agent running, stop this and the same packets go to Datadog unchanged.

    python tools/statsd_listener.py --out logs/metrics.log
"""
import argparse
import os
import socket
from datetime import datetime


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8125)
    ap.add_argument("--out", default="logs/metrics.log")
    a = ap.parse_args()
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("127.0.0.1", a.port))
    print(f"listening on udp://127.0.0.1:{a.port}, writing to {a.out}", flush=True)
    with open(a.out, "a", buffering=1) as f:
        while True:
            data, _ = sock.recvfrom(65535)
            for line in data.decode("utf-8", "replace").splitlines():
                f.write(f"{datetime.now().isoformat(timespec='seconds')} {line}\n")


if __name__ == "__main__":
    main()
