"""非法报文应导致断开连接，不应崩溃或 hang"""
import socket

def _send_and_expect_close(port: int, pkt: bytes, timeout=2.0):
    s = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    try:
        s.sendall(pkt)
        data = s.recv(16)
        assert data == b"", f"expected close, got {data.hex()}"
    finally:
        s.close()


def test_invalid_packet_type(broker_port):
    """type=15 非法"""
    _send_and_expect_close(broker_port, b"\xf0\x00")


def test_type_0_illegal(broker_port):
    """type=0 保留，非法"""
    _send_and_expect_close(broker_port, b"\x00\x00")


def test_connect_with_bad_flags(broker_port):
    """CONNECT 固定头 flags 必须 0，0x11 非法"""
    _send_and_expect_close(broker_port, b"\x11\x00")

def test_subscribe_with_bad_flags(broker_port):
    """SUBSCRIBE 固定头必须是 0x82，0x80 非法"""
    # 先发一个正常 CONNECT
    s = socket.create_connection(("127.0.0.1", broker_port), timeout=2)
    try:
        payload = (
            b"\x00\x04MQTT\x04\x02\x00\x3c\x00\x01t"
        )
        s.sendall(b"\x10" + bytes([len(payload)]) + payload)
        _ = s.recv(4)  # CONNACK

        # 发一个 flags=0（而非 0x2）的 SUBSCRIBE，最小 body: mid + filter + qos
        body = b"\x00\x01" + b"\x00\x03abc" + b"\x00"
        s.sendall(b"\x80" + bytes([len(body)]) + body)
        data = s.recv(16)
        assert data == b"", "broker should reject SUBSCRIBE with flags=0"
    finally:
        s.close()


from mqtt_client import MQTTClient, encode_remaining_length  # noqa: E402


def _mqtt_bytes(value: bytes) -> bytes:
    return len(value).to_bytes(2, "big") + value


def _connect_packet(client_id: bytes, extra: bytes = b"") -> bytes:
    payload = b"\x00\x04MQTT\x04\x02\x00\x3c" + _mqtt_bytes(client_id) + extra
    return b"\x10" + encode_remaining_length(len(payload)) + payload


def _raw_connected(port: int) -> socket.socket:
    s = socket.create_connection(("127.0.0.1", port), timeout=2)
    s.sendall(_connect_packet(b"ok"))
    data = s.recv(4)
    assert data == b"\x20\x02\x00\x00", f"unexpected CONNACK: {data.hex()}"
    return s


def _expect_closed_after(sock: socket.socket, packet: bytes):
    sock.sendall(packet)
    data = sock.recv(16)
    assert data == b"", f"expected protocol error close, got {data.hex()}"


def test_connect_rejects_invalid_utf8_client_id_and_trailing_data(broker_port):
    for client_id, extra in [
        (b"audit-client\x00suffix", b""),
        (b"\xc0\x80", b""),
        (b"\xed\xa0\x80", b""),
        (b"valid", b"\x00"),
    ]:
        s = socket.create_connection(("127.0.0.1", broker_port), timeout=2)
        try:
            _expect_closed_after(s, _connect_packet(client_id, extra))
        finally:
            s.close()


def test_invalid_client_id_with_nul_does_not_take_over_session(broker_port):
    original = MQTTClient(port=broker_port, client_id="audit-client")
    original.connect()
    try:
        bad = socket.create_connection(("127.0.0.1", broker_port), timeout=2)
        try:
            _expect_closed_after(bad, _connect_packet(b"audit-client\x00suffix"))
        finally:
            bad.close()
        # 原连接必须保持有效，不能被 NUL 截断后的同名会话接管。
        original.ping()
    finally:
        original.disconnect()


def test_publish_rejects_invalid_utf8_topic(broker_port):
    for topic in [b"a\x00b", b"\xc0\x80", b"\xed\xa0\x80"]:
        s = _raw_connected(broker_port)
        try:
            body = _mqtt_bytes(topic)
            _expect_closed_after(
                s, b"\x30" + encode_remaining_length(len(body)) + body
            )
        finally:
            s.close()


def test_publish_accepts_binary_payload_containing_nul(broker_port):
    s = _raw_connected(broker_port)
    try:
        body = _mqtt_bytes(b"bin/topic") + b"\x00\xff\xc0"
        s.sendall(b"\x30" + encode_remaining_length(len(body)) + body)
        s.sendall(b"\xc0\x00")
        assert s.recv(2) == b"\xd0\x00", "valid binary payload should be accepted"
    finally:
        s.close()


def test_subscribe_rejects_invalid_utf8_filter_and_reserved_qos(broker_port):
    for body in [
        b"\x00\x01" + _mqtt_bytes(b"a\x00b") + b"\x00",
        b"\x00\x01" + _mqtt_bytes(b"\xc0\x80") + b"\x00",
        b"\x00\x01" + _mqtt_bytes(b"a") + b"\x80",  # reserved bits set
        b"\x00\x01" + _mqtt_bytes(b"a") + b"\x03",  # reserved QoS value
    ]:
        s = _raw_connected(broker_port)
        try:
            _expect_closed_after(
                s, b"\x82" + encode_remaining_length(len(body)) + body
            )
        finally:
            s.close()
