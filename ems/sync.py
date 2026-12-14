"""Drain the SQLite archive into MySQL and InfluxDB independently."""
import os
import sqlite3
import time

if __package__:
    from .monitor import initialize, export
else:
    from monitor import initialize, export

DDL = [
    """CREATE TABLE IF NOT EXISTS stations(
         station VARCHAR(48) PRIMARY KEY, device_type VARCHAR(48) NOT NULL
       ) ENGINE=InnoDB""",
    """CREATE TABLE IF NOT EXISTS telemetry(
         station VARCHAR(48) NOT NULL, ts_ms BIGINT NOT NULL,
         voltage DOUBLE NOT NULL, current_a DOUBLE NOT NULL, temperature DOUBLE NOT NULL,
         soc DOUBLE NOT NULL, soh DOUBLE NOT NULL, power_kw DOUBLE NOT NULL,
         frequency DOUBLE NOT NULL, alarm BOOLEAN NOT NULL,
         PRIMARY KEY(station,ts_ms), FOREIGN KEY(station) REFERENCES stations(station)
       ) ENGINE=InnoDB""",
    """CREATE TABLE IF NOT EXISTS alarms(
         station VARCHAR(48) NOT NULL, ts_ms BIGINT NOT NULL,
         code VARCHAR(48) NOT NULL, temperature DOUBLE NOT NULL,
         PRIMARY KEY(station,ts_ms,code),
         FOREIGN KEY(station,ts_ms) REFERENCES telemetry(station,ts_ms)
       ) ENGINE=InnoDB""",
]


def connect():
    import pymysql
    return pymysql.connect(host=os.environ["MYSQL_HOST"], user=os.environ["MYSQL_USER"],
                           password=os.environ["MYSQL_PASSWORD"], database=os.environ["MYSQL_DATABASE"],
                           connect_timeout=5, read_timeout=10, write_timeout=10)


def mysql_batch(local, remote):
    # Keep a separate outbox receipt so an Influx outage cannot block MySQL.
    local.execute("CREATE TABLE IF NOT EXISTS mysql_sent(ts_ms INTEGER PRIMARY KEY)")
    rows = local.execute("""SELECT s.ts_ms,voltage,current,temperature,soc,soh,power,frequency,alarm
        FROM samples s LEFT JOIN mysql_sent m USING(ts_ms)
        WHERE m.ts_ms IS NULL ORDER BY s.ts_ms LIMIT 500""").fetchall()
    if not rows:
        return 0
    with remote.cursor() as cur:
        for statement in DDL:
            cur.execute(statement)
        cur.execute("""INSERT INTO stations VALUES ('station01','simulated BMS/PCS')
                       ON DUPLICATE KEY UPDATE station='station01'""")
        cur.executemany("""INSERT INTO telemetry VALUES
            ('station01',%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON DUPLICATE KEY UPDATE station='station01'""", rows)
        alarms = [(r[0], r[3]) for r in rows if r[8]]
        if alarms:
            cur.executemany("""INSERT INTO alarms VALUES ('station01',%s,'high_temperature',%s)
                               ON DUPLICATE KEY UPDATE station='station01'""", alarms)
    remote.commit()
    # Retrying after a crash between commits is safe because keys are deterministic.
    with local:
        local.executemany("INSERT OR IGNORE INTO mysql_sent VALUES (?)", [(r[0],) for r in rows])
    return len(rows)


def sync_mysql(db):
    with connect() as remote:
        while mysql_batch(db, remote):
            pass


if __name__ == "__main__":
    import sys
    db = sqlite3.connect("/data/ems.sqlite", timeout=15)
    initialize(db)
    action = {"mysql": sync_mysql, "influx": export}[sys.argv[1]]
    while True:
        try:
            action(db)
        except Exception as error:
            print(type(error).__name__, str(error), flush=True)
        time.sleep(3)
