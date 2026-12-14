"""Read-only Modbus TCP station for local integration tests."""
import argparse
import socketserver
import struct
import time


class Station(socketserver.StreamRequestHandler):
    def handle(self):
        self.connection.settimeout(5)
        while request := self.rfile.read(12):
            if len(request) != 12:
                return
            tx, proto, length, unit, function, start, count = struct.unpack(">HHHBBHH", request)
            if (proto, length, unit) != (0, 6, 1):
                return
            if (function, start, count) != (3, 0, 7):
                self.wfile.write(struct.pack(">HHHBBB", tx, 0, 3, 1, function | 128, 2))
                continue
            temperature = self.server.temperature
            if getattr(self.server, "cycle", False) and int(time.time() // 8) % 2:
                temperature = 350
            self.wfile.write(struct.pack(">HHHBBBHhhHHhH", tx, 0, 17, 1, 3, 14,
                                         5120, -125, temperature, 780, 965, -64, 5000))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=1502)
    parser.add_argument("--temperature", type=float, default=58.5)
    parser.add_argument("--bind", default="127.0.0.1")
    parser.add_argument("--cycle", action="store_true")
    args = parser.parse_args()
    with socketserver.ThreadingTCPServer((args.bind, args.port), Station) as server:
        server.temperature = round(args.temperature * 10)
        server.cycle = args.cycle
        server.serve_forever()
