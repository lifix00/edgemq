"""Store station samples locally and optionally export them to InfluxDB 2."""
import argparse
import json
import math
import os
import sqlite3
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen

FIELDS = ("voltage", "current", "temperature", "soc", "soh", "power", "frequency")


def initialize(db):
    db.execute("""CREATE TABLE IF NOT EXISTS samples(
        ts_ms INTEGER PRIMARY KEY, voltage REAL, current REAL, temperature REAL,
        soc REAL, soh REAL, power REAL, frequency REAL, alarm INTEGER,
        exported INTEGER DEFAULT 0)""")


def store(db, payload):
    data = json.loads(payload)
    ts = data["ts_ms"]
    if type(ts) is not int or not 0 < ts < 2**63:
        raise ValueError("invalid timestamp")
    values = [data[key] for key in FIELDS]
    if not all(type(v) in (float, int) and math.isfinite(v) for v in values):
        raise ValueError("invalid reading")
    if not (0 <= data["soc"] <= 100 and 0 <= data["soh"] <= 100):
        raise ValueError("invalid percentage")
    alarm = int(data["temperature"] >= 55)
    with db:
        db.execute("INSERT OR IGNORE INTO samples VALUES (?,?,?,?,?,?,?,?,?,0)",
                   (ts, *values, alarm))
    return ts, alarm


def export(db):
    query = urlencode(dict(org=os.environ["INFLUX_ORG"], bucket=os.environ["INFLUX_BUCKET"],
                           precision="ms"))
    url = os.environ["INFLUX_URL"].rstrip("/") + "/api/v2/write?" + query
    while rows := db.execute("SELECT * FROM samples WHERE exported=0 ORDER BY ts_ms LIMIT 500").fetchall():
        lines = []
        for row in rows:
            fields = ",".join(f"{k}={v}" for k, v in zip(FIELDS, row[1:8]))
            lines.append(f"ems,station=station01 {fields},alarm={row[8]}i {row[0]}")
        req = Request(url, data="\n".join(lines).encode(),
                      headers={"Authorization": "Token " + os.environ["INFLUX_TOKEN"],
                               "Content-Type": "text/plain"})
        with urlopen(req, timeout=5) as response:
            if response.status != 204:
                raise RuntimeError("unexpected InfluxDB response")
        with db:
            db.executemany("UPDATE samples SET exported=1 WHERE ts_ms=?", [(r[0],) for r in rows])


def monitor(db, host, port):
    import paho.mqtt.client as mqtt

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="ems-monitor",
                         clean_session=False, manual_ack=True)
    last = time.monotonic()
    offline = False

    def connected(client, userdata, flags, reason, properties):
        if reason.is_failure:
            raise RuntimeError(str(reason))
        client.subscribe("ems/station01/telemetry", qos=1)

    def received(client, userdata, msg):
        nonlocal last, offline
        try:
            ts, alarm = store(db, msg.payload)
        except (ValueError, TypeError, KeyError, OverflowError) as error:
            print("Invalid telemetry:", error, flush=True)
        else:
            age = max(0, time.time() - ts / 1000)
            last = time.monotonic() - age
            offline = False
            print("HIGH TEMPERATURE" if alarm else "OK", msg.payload.decode(), flush=True)
        if msg.qos:
            client.ack(msg.mid, msg.qos)

    client.on_connect = connected
    client.on_message = received
    client.connect(host, port, 30)
    while True:
        if client.loop(timeout=1) != mqtt.MQTT_ERR_SUCCESS:
            time.sleep(1)
            try:
                client.reconnect()
            except OSError:
                pass
        if not offline and time.monotonic() - last > 7:
            print("OFFLINE: telemetry timeout", flush=True)
            offline = True


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["monitor", "report", "export"])
    parser.add_argument("--db", default="ems.sqlite")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", default=1883, type=int)
    args = parser.parse_args()
    db = sqlite3.connect(args.db)
    initialize(db)
    if args.action == "monitor":
        monitor(db, args.host, args.port)
    elif args.action == "export":
        export(db)
    else:
        for row in db.execute("""SELECT date(ts_ms/1000,'unixepoch','localtime'),
            count(*), max(temperature), round(avg(soc),2), sum(alarm)
            FROM samples GROUP BY 1 ORDER BY 1 DESC LIMIT 30"""):
            print("date=%s samples=%d max_temp=%.1f avg_soc=%.2f alarm_samples=%d" % row)
