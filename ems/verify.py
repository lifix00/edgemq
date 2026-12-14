"""Verify new normal and alarm samples through SQL, Flux, and Grafana's query API."""
import base64
import csv
import io
import json
import os
import time
from urllib.request import Request, urlopen

from sync import connect

GRAFANA = "http://grafana:3000"
AUTH = "Basic " + base64.b64encode(("admin:" + os.environ["GRAFANA_PASSWORD"]).encode()).decode()


def request(url, auth, payload=None, content_type="application/json"):
    req = Request(url, data=payload, headers={"Authorization": auth, "Content-Type": content_type})
    with urlopen(req, timeout=8) as response:
        return response.read().decode()


def verify(start):
    with connect() as db, db.cursor() as cur:
        cur.execute("""SELECT t.ts_ms,t.temperature,t.alarm,a.code FROM telemetry t
          LEFT JOIN alarms a USING(station,ts_ms)
          WHERE station='station01' AND t.ts_ms >= %s ORDER BY t.ts_ms""", (start,))
        rows = cur.fetchall()
    if not rows or {r[2] for r in rows} != {0, 1}:
        raise ValueError("waiting for both MySQL temperature states")
    for _, temp, alarm, code in rows:
        if (temp, alarm, code) not in ((58.5, 1, "high_temperature"), (35.0, 0, None)):
            raise ValueError("inconsistent MySQL alarm")
    # Compare identical timestamps, not just total row counts from unrelated runs.
    wanted = {alarm: next((r[0], r[1]) for r in rows if r[2] == alarm) for alarm in (0, 1)}
    flux = '''from(bucket:"ems") |> range(start:-5m)
      |> filter(fn:(r) => r._measurement == "ems" and r.station == "station01" and r._field == "temperature")
      |> map(fn:(r) => ({r with ts: int(v:r._time) / 1000000}))'''
    raw = request(os.environ["INFLUX_URL"] + "/api/v2/query?org=edgemq",
                  "Token " + os.environ["INFLUX_TOKEN"], flux.encode(), "application/vnd.flux")
    records = csv.DictReader(line for line in io.StringIO(raw) if not line.startswith("#"))
    points = {(int(row["ts"]), float(row["_value"])) for row in records}
    if not set(wanted.values()).issubset(points):
        raise ValueError("waiting for matching InfluxDB timestamps")
    board = json.loads(request(GRAFANA + "/api/dashboards/uid/edgemq-station01", AUTH))["dashboard"]
    if len(board["panels"]) != 8:
        raise ValueError("dashboard does not have eight panels")
    queries = []
    for i, panel in enumerate(board["panels"]):
        query = panel["targets"][0]["query"].replace("${bucket}", "ems")
        queries.append(dict(refId=chr(65+i), datasource=panel["datasource"], query=query,
                            intervalMs=1000, maxDataPoints=1000))
    payload = {"from": str(start-1000), "to": str(int(time.time()*1000)+1000), "queries": queries}
    result = json.loads(request(GRAFANA + "/api/ds/query", AUTH, json.dumps(payload).encode()))["results"]
    for q in queries:
        frames = result[q["refId"]]["frames"]
        values = [v for frame in frames for v in frame["data"]["values"][-1] if v is not None]
        if not values or (q["refId"] == "A" and not {35.0, 58.5}.issubset(values)):
            raise ValueError("waiting for Grafana panel " + q["refId"])
    print(json.dumps({"verified": True, "mysql_and_influx_samples": wanted, "grafana_panels": 8}))


if __name__ == "__main__":
    start = int(time.time()*1000)
    deadline = time.monotonic()+150
    while True:
        try:
            verify(start)
            break
        except Exception as e:
            if time.monotonic() >= deadline:
                raise
            print("waiting:", type(e).__name__, str(e), flush=True)
            time.sleep(4)
