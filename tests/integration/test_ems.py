"""Loopback integration test. Run with a built C++ broker and gateway."""
import json
import os
from pathlib import Path
import socketserver
import sqlite3
import subprocess
import threading


from ems import monitor, simulator
from mqtt_client import MQTTClient


DEFAULT_GATEWAY = Path(__file__).resolve().parents[2] / "build/cpp/ems-gateway"


def test_modbus_gateway(broker_port):
    gateway = Path(os.getenv("EMS_GATEWAY", DEFAULT_GATEWAY)).resolve()
    with socketserver.ThreadingTCPServer(("127.0.0.1", 0), simulator.Station) as station:
        station.temperature = 585
        worker = threading.Thread(target=station.serve_forever)
        worker.start()
        client = MQTTClient(port=broker_port, client_id="ems-check", timeout=4)
        try:
            client.connect()
            assert client.subscribe("ems/station01/+", 1) == (1,)
            subprocess.run([str(gateway), "127.0.0.1", str(station.server_address[1]),
                            "127.0.0.1", str(broker_port), "--once"], check=True, timeout=10)
            data = {}
            for _ in range(2):
                topic, payload, qos, _, mid, _ = client.recv_publish_ex()
                assert qos == 1
                client.send_puback(mid)
                data[topic] = payload
            assert data["ems/station01/alarm"] == b"high_temperature"
            sample = data["ems/station01/telemetry"]
            assert json.loads(sample)["temperature"] == 58.5
            db = sqlite3.connect(":memory:")
            monitor.initialize(db)
            assert monitor.store(db, sample)[1] == 1
            db.close()
        finally:
            client.close()
            station.shutdown()
            worker.join()
