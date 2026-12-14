"""Opt-in MySQL outage drill for edgemq-lab. Run from the Docker host."""
import json
from pathlib import Path
import subprocess
import time

HERE = Path(__file__).resolve().parent
COMPOSE = ["docker", "compose", "--env-file", ".env", "-f", "compose.yaml"]
LOCAL = """
import json, sqlite3, sys
db = sqlite3.connect("file:/data/ems.sqlite?mode=ro", uri=True)
rows = db.execute('''SELECT s.ts_ms,s.temperature,s.alarm,s.exported,m.ts_ms IS NOT NULL
                     FROM samples s LEFT JOIN mysql_sent m USING(ts_ms)
                     WHERE s.ts_ms > ? ORDER BY s.ts_ms''', (int(sys.argv[1]),))
print(json.dumps(list(rows)))
"""
REMOTE = """
from sync import connect
import sys, json
with connect() as db, db.cursor() as cur:
    cur.execute('''SELECT t.ts_ms,t.temperature,t.alarm,a.code FROM telemetry t
                   LEFT JOIN alarms a USING(station,ts_ms)
                   WHERE t.station='station01' AND t.ts_ms BETWEEN %s AND %s
                   ORDER BY t.ts_ms''', (int(sys.argv[1]),int(sys.argv[2])))
    print(json.dumps(cur.fetchall()))
"""


def compose(*args):
    return subprocess.check_output([*COMPOSE, *map(str, args)], cwd=HERE, text=True, timeout=45)


def query(code, *args):
    return json.loads(compose("exec", "-T", "mysql-sync", "python", "-c", code, *args))


def verify_rows(rows, remote):
    expected = [[ts, temp, alarm, "high_temperature" if alarm else None]
                for ts, temp, alarm, *_ in rows]
    if remote != expected:
        raise ValueError("MySQL rows or alarms differ from SQLite")


def run():
    running = set(compose("ps", "--status", "running", "--services").split())
    required = {"mysql", "mysql-sync", "influx", "influx-sync", "monitor", "gateway", "broker", "station"}
    if required - running:
        raise SystemExit(f"Missing running services: {sorted(required - running)}")
    query(REMOTE, 0, 0)
    try:
        compose("stop", "-t", 10, "mysql")
        baseline = query("""import sqlite3
print(sqlite3.connect('file:/data/ems.sqlite?mode=ro', uri=True)
      .execute('SELECT COALESCE(MAX(ts_ms),0) FROM samples').fetchone()[0])""")
        deadline = time.monotonic() + 50
        while True:
            time.sleep(2)
            rows = query(LOCAL, baseline)
            if any(r[4] for r in rows):
                raise RuntimeError("unexpected MySQL receipt during outage")
            if len(rows) >= 8 and {r[2] for r in rows} == {0, 1} and sum(r[3] for r in rows) >= 5:
                break
            if time.monotonic() >= deadline:
                raise TimeoutError("insufficient new samples, alarm transitions or InfluxDB receipts")
        print(f"MySQL offline: {len(rows)} pending, {sum(r[3] for r in rows)} confirmed by InfluxDB")
    finally:
        compose("start", "mysql")

    started = time.monotonic()
    while True:
        synced = query(LOCAL, baseline)[:len(rows)]
        if len(synced) == len(rows) and all(r[3] and r[4] for r in synced):
            break
        if time.monotonic() - started > 120:
            raise TimeoutError("outage samples still pending")
        time.sleep(1)
    verify_rows(rows, query(REMOTE, rows[0][0], rows[-1][0]))
    print(json.dumps(dict(verified=True, outage_samples=len(rows),
                          alarms=sum(r[2] for r in rows), missing=0,
                          recovery_seconds=round(time.monotonic()-started, 2))))


if __name__ == "__main__":
    run()
