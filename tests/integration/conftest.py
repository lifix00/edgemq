"""共享 fixture：启动/停止 broker 进程，随机端口"""

import socket
import os
from pathlib import Path
import pytest
import time
import subprocess
import signal

DEFAULT_BROKER = Path(__file__).resolve().parents[2] / "build/cpp/mqtt-broker"
BROKER_BIN = Path(os.environ.get("BROKER_BIN", DEFAULT_BROKER)).resolve()
BROKER_CMD = [str(BROKER_BIN)]
if "BROKER_IO_THREADS" in os.environ:
    BROKER_CMD.extend(["--io-threads", os.environ["BROKER_IO_THREADS"]])


def _free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("0.0.0.0", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _wait_port(proc, host: str, port: int, timeout: float = 3.0):
    deadline = time.time() + timeout
    while time.time() < deadline and proc.poll() is None:
        try:
            s = socket.create_connection((host, port), timeout=0.2)
            s.close()
            return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"broker did not start listening on {host}:{port}")


@pytest.fixture
def broker_port(broker_factory):
    port, _ = broker_factory()
    return port


@pytest.fixture
def broker_factory(tmp_path):
    """启动带自定义参数的 Broker，返回 (port, proc)；测试结束统一清理。"""
    if not BROKER_BIN.exists():
        pytest.fail(f"broker binary not found: {BROKER_BIN} (run make first)")
    procs = []

    def start(*args):
        state_path = tmp_path / f"factory-state-{len(procs)}.bin"
        # 端口探测与子进程 bind 之间仍有竞争窗口。
        for attempt in range(3):
            port = _free_port()
            log_path = tmp_path / f"factory-broker-{port}.log"
            with log_path.open("w") as log:
                proc = subprocess.Popen(
                    [*BROKER_CMD, "--port", str(port), "--state-file", str(state_path), *args],
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
            try:
                _wait_port(proc, "127.0.0.1", port)
            except RuntimeError as error:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
                output = log_path.read_text(errors="replace")
                if attempt < 2 and "bind: Address already in use" in output:
                    continue
                raise RuntimeError(f"{error}\n{output}") from error
            proc.log_path = log_path
            procs.append(proc)
            return port, proc

    yield start

    for proc in procs:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        output = proc.log_path.read_text(errors="replace")
        if output:
            print(f"\n--- broker log ({proc.log_path}) ---\n{output}\n--------")
