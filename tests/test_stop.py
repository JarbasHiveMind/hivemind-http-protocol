"""``stop()`` ends a real listener and reports its clients as gone."""
import base64
import http.client
import socket
import threading
import time
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import hivemind_http_protocol
from hivemind_http_protocol import (ConnectHandler, HiveMindHttpHandler,
                                    HiveMindHttpProtocol)


@pytest.fixture
def listener(monkeypatch):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    row = SimpleNamespace(client_id=1, name="S0", password=None, allowed_types=[],
                          can_broadcast=False, can_propagate=False,
                          can_escalate=False, is_admin=False)
    node = MagicMock()
    node.db.get_client_by_api_key.return_value = row
    # the core ends with client.disconnect()
    node.handle_client_disconnected.side_effect = lambda client: client.disconnect()
    protocol = HiveMindHttpProtocol(
        config={"host": "127.0.0.1", "port": port}, hm_protocol=node)
    protocol.port = port
    # another test module can leave its own node on this class
    monkeypatch.setattr(ConnectHandler, "hm_protocol", node)
    yield protocol
    protocol.stop()
    HiveMindHttpHandler.redis_state = None


def _start(protocol):
    thread = threading.Thread(target=protocol.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not _listens(protocol.port):
        assert time.monotonic() < deadline
        time.sleep(0.02)
    return thread


def _listens(port):
    with socket.socket() as s:
        return s.connect_ex(("127.0.0.1", port)) == 0


def _connect(protocol, key="key"):
    auth = base64.b64encode(f"S0:{key}".encode()).decode()
    connection = http.client.HTTPConnection("127.0.0.1", protocol.port, timeout=5)
    connection.request("POST", f"/connect?authorization={auth}")
    assert b"Connected" in connection.getresponse().read()
    return connection


def _gone(protocol):
    return [c.args[0].key for c in
            protocol.hm_protocol.handle_client_disconnected.call_args_list]


def test_stop_closes_the_port_and_each_client(listener):
    thread = _start(listener)
    connection = _connect(listener)  # stays open, as keep-alive does

    listener.stop()
    listener.stop()
    thread.join(5)

    assert not thread.is_alive()
    assert not _listens(listener.port)
    assert connection.sock.recv(1) == b""
    assert _gone(listener) == ["key"]
    assert "key" not in HiveMindHttpHandler.registry


def test_stop_keeps_the_session_that_other_replicas_share(listener):
    thread = _start(listener)
    HiveMindHttpHandler.redis_state = redis = MagicMock()
    redis.get_nonce.return_value = "nonce"
    redis.held_elsewhere.return_value = False
    _connect(listener)

    listener.stop()
    thread.join(5)

    listener.hm_protocol.handle_client_disconnected.assert_called_once()
    redis.disconnect.assert_not_called()
    redis.let_go.assert_called_once()


def test_a_redis_that_fails_does_not_hide_the_stop_from_the_core(listener):
    thread = _start(listener)
    HiveMindHttpHandler.redis_state = redis = MagicMock()
    redis.get_nonce.return_value = "nonce"
    redis.held_elsewhere.return_value = False
    redis.let_go.side_effect = ConnectionError("no redis")
    connections = [_connect(listener, key) for key in ("one", "two")]

    listener.stop()
    thread.join(5)

    assert not thread.is_alive()
    assert _gone(listener) == ["one", "two"]
    for connection in connections:
        connection.close()


def test_a_callback_that_fails_does_not_hold_the_stop(listener):
    thread = _start(listener)
    connections = [_connect(listener, key) for key in ("one", "two")]
    listener.hm_protocol.handle_client_disconnected.side_effect = RuntimeError("no")

    listener.stop()
    thread.join(5)

    assert not thread.is_alive()
    assert _gone(listener) == ["one", "two"]
    for connection in connections:
        connection.close()


def test_a_request_that_does_not_end_does_not_hold_the_stop(listener, monkeypatch):
    monkeypatch.setattr(hivemind_http_protocol, "CLOSE_TIMEOUT", 0.3)
    thread = _start(listener)
    _connect(listener)

    async def never():
        await hivemind_http_protocol.asyncio.sleep(30)

    monkeypatch.setattr(listener._server, "close_all_connections", never)
    listener.stop()
    thread.join(3)

    assert not thread.is_alive()
    assert not _listens(listener.port)
    assert _gone(listener) == ["key"]


def test_run_returns_at_once_after_a_stop(listener):
    listener.stop()
    thread = threading.Thread(target=listener.run, daemon=True)
    thread.start()
    thread.join(5)

    assert not thread.is_alive()
    assert not _listens(listener.port)
