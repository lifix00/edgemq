"""Compare local Release brokers over TCP. Validate every delivery and PUBACK."""
import argparse
import csv
from pathlib import Path
import struct
import sys
import time

from bench_compare import BrokerProcess, build_publish, prepare_1to1


def expect(sock, expected):
    data = bytearray()
    while len(data) < len(expected):
        chunk = sock.recv(len(expected) - len(data))
        if not chunk:
            raise ConnectionError("broker closed before the batch was complete")
        data.extend(chunk)
    if data != expected:
        raise ValueError("unexpected MQTT bytes or message order")


def make_batch(index, window):
    requests, deliveries, acks = bytearray(), bytearray(), bytearray()
    for mid in range(1, window + 1):
        payload = struct.pack(">IH58x", index, mid)
        requests.extend(build_publish("bench/a", payload, 1, mid))
        deliveries.extend(build_publish("bench/a", payload, 0))
        acks.extend(struct.pack(">BBH", 0x40, 2, mid))
    return requests, acks, deliveries


def measure(binary, batches, window, workers):
    with BrokerProcess("ours", binary, "", workers) as broker:
        sub, pub = prepare_1to1(broker.port)
        try:
            # Reuse packet IDs only after all previous acknowledgements arrived.
            def exchange(batch):
                requests, acks, deliveries = batch
                pub.sock.sendall(requests)
                expect(pub.sock, acks)
                expect(sub.sock, deliveries)

            for _ in range(32):
                exchange(batches[0])
            start = time.perf_counter()
            for batch in batches:
                exchange(batch)
            return len(batches) * window / (time.perf_counter() - start)
        finally:
            pub.disconnect()
            sub.disconnect()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("brokers", nargs="+", type=Path)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--window", type=int, default=32)
    parser.add_argument("--batches", type=int, default=1024)
    parser.add_argument("--io-threads", type=int, default=0, metavar="N")
    args = parser.parse_args()
    if not 0 <= args.io_threads <= 32:
        parser.error("io-threads must be 0..32")
    if args.rounds < 1 or args.batches < 1 or not 1 <= args.window <= 65535:
        parser.error("rounds and batches must be positive, window must be 1..65535")
    batches = [make_batch(i, args.window) for i in range(args.batches)]
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["round", "broker", "window", "verified_messages_per_second"])
    for i in range(args.rounds):
        order = args.brokers if i % 2 == 0 else reversed(args.brokers)
        for binary in order:
            rate = measure(binary.resolve(), batches, args.window, args.io_threads)
            writer.writerow([i + 1, binary, args.window, f"{rate:.1f}"])
            sys.stdout.flush()


if __name__ == "__main__":
    main()
