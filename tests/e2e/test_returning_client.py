"""An HTTP satellite loses power and connects again with the same access key.

Two real HTTP clients talk to a real listener in front of a real server. A
satellite that loses power sends no ``/disconnect``, so the listener still has
its old connection when it returns.
"""
import asyncio
import socket
import threading
import time
from unittest.mock import patch

import pytest
import requests
from hivemind_bus_client.http_client import HiveMindHTTPClient
from hivemind_bus_client.identity import NodeIdentity
from hivemind_bus_client.message import HiveMessage, HiveMessageType
from hivescope import TopologyBuilder
from json_database import JsonStorage
from ovos_bus_client.message import Message
from ovos_bus_client.session import Session
from ovos_utils.fakebus import FakeBus
from tornado.ioloop import IOLoop

from hivemind_http_protocol import (LIVENESS_TIMEOUT, HiveMindHttpHandler,
                                    HiveMindHttpProtocol)
from test_conn_nonce_persistence import _redis_state

PASSWORD = "returning-horse-battery-staple-92"
UTTERANCE = "recognizer_loop:utterance"


@pytest.fixture
def server(monkeypatch):
    """A hivemind-core with an HTTP listener on ``server.http_port``."""
    saved = {name: getattr(HiveMindHttpHandler, name) for name in
             ("hm_protocol", "registry", "redis_state", "session_backend")}
    builder = TopologyBuilder()
    master = builder.add_master("M0")
    for name in ("kitchen", "bedroom"):
        master.register_satellite(f"{name}-key", password=PASSWORD,
                                  allowed_types=[UTTERANCE])
    builder.start_all()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        master.http_port = sock.getsockname()[1]
    loops = []
    # run() installs a policy, which would hide the loop that listen() sets
    monkeypatch.setattr(asyncio, "set_event_loop_policy", lambda policy: None)

    def listen():
        asyncio.set_event_loop(asyncio.new_event_loop())
        loops.append(IOLoop.current())
        HiveMindHttpProtocol(
            config={"host": "127.0.0.1", "port": master.http_port},
            hm_protocol=master.hm_protocol).run()

    thread = threading.Thread(target=listen, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while True:
        try:
            socket.create_connection(("127.0.0.1", master.http_port), 1).close()
            break
        except OSError:
            assert time.monotonic() < deadline, "the listener did not start"
            time.sleep(0.05)
    try:
        yield master
    finally:
        loops[0].add_callback(loops[0].stop)
        thread.join(timeout=10)
        assert not thread.is_alive()
        loops[0].close(all_fds=True)
        builder.stop_all()
        for name, value in saved.items():
            setattr(HiveMindHttpHandler, name, value)


@pytest.fixture
def redis_server(server):
    """``server`` with the Redis session backend, on a stand-in for Redis."""
    HiveMindHttpHandler.redis_state = _redis_state()  # server restores it
    HiveMindHttpHandler.session_backend = "redis"
    return server


@pytest.fixture
def boot(server, tmp_path):
    """Start the program of a satellite. The identity on its disk survives."""
    clients = []

    def _boot(name):
        identity = NodeIdentity(JsonStorage(str(tmp_path / f"{name}.json")))
        identity.name = name
        identity.noise_key = str(tmp_path / f"{name}.noise")
        client = HiveMindHTTPClient(
            key=f"{name}-key", password=PASSWORD, host="http://127.0.0.1",
            port=server.http_port, useragent=name, identity=identity,
            internal_bus=FakeBus(session=Session(f"{name}-session")))
        client.heard = []
        client.on_mycroft("speak", lambda m: client.heard.append(m.data["utterance"]))
        clients.append(client)
        return client

    yield _boot
    for client in clients:
        client.shutdown()
        client.join(timeout=10)


def _lose_power(client):
    """Stop the client with no ``/disconnect``."""
    client.connected.clear()
    client.shutdown()
    client.join(timeout=10)
    assert not client.is_alive()


def _post(client, route, timeout=20):
    return requests.post(client.base_url + route, timeout=timeout,
                         params={"authorization": client.auth}).json()


def _ask(server, client, text):
    """Ask, answer on the OVOS bus, and return the request that OVOS got."""
    client.emit(Message(UTTERANCE, {"utterances": [text]},
                        {"session": Session("abc", lang="pt-PT").serialize()}))
    request = server.agent_protocol.last_injected(UTTERANCE)
    assert request.data["utterances"] == [text]
    assert request.context["session"]["lang"] == "pt-PT"
    server.emit_on_bus(request.reply("speak", {"utterance": f"answer to {text}"}))
    deadline = time.monotonic() + 10
    while f"answer to {text}" not in client.heard and time.monotonic() < deadline:
        time.sleep(0.05)
    assert client.heard[-1:] == [f"answer to {text}"]
    return request


def test_a_satellite_that_lost_power_gets_its_session_back(server, boot):
    bedroom, kitchen = boot("bedroom"), boot("kitchen")
    bedroom.connect(handshake_max_retries=0)
    kitchen.connect(handshake_max_retries=0)
    before = _ask(server, kitchen, "before")
    _lose_power(kitchen)

    kitchen = boot("kitchen")
    kitchen.connect(handshake_max_retries=0)
    after = _ask(server, kitchen, "after")

    assert after.context["source"] == before.context["source"]
    assert after.context["session"]["session_id"] == before.context["session"]["session_id"]
    _ask(server, bedroom, "bedroom")
    assert kitchen.heard == ["answer to after"]
    assert bedroom.heard == ["answer to bedroom"]


def test_a_live_connection_does_not_end_when_its_key_connects_again(server, boot):
    kitchen = boot("kitchen")
    kitchen.connect(handshake_max_retries=0)

    assert _post(kitchen, "/connect") == {"status": "Connected"}

    _ask(server, kitchen, "still here")


def test_a_satellite_that_was_silent_for_long_does_not_wait(server, boot):
    kitchen = boot("kitchen")
    kitchen.connect(handshake_max_retries=0)
    dead = HiveMindHttpHandler.registry.get("kitchen-key")
    _lose_power(kitchen)
    dead.last_request -= LIVENESS_TIMEOUT

    assert _post(kitchen, "/connect", timeout=2) == {"status": "Connected"}

    assert HiveMindHttpHandler.registry.get("kitchen-key") is not dead


def test_a_connect_that_nobody_waits_for_takes_no_connection(server, boot):
    kitchen = boot("kitchen")
    kitchen.connect(handshake_max_retries=0)
    dead = HiveMindHttpHandler.registry.get("kitchen-key")
    _lose_power(kitchen)

    with pytest.raises(requests.Timeout):
        _post(kitchen, "/connect", timeout=1)
    time.sleep(dead.last_request + LIVENESS_TIMEOUT + 1 - time.monotonic())

    assert HiveMindHttpHandler.registry.get("kitchen-key") is dead


@pytest.mark.parametrize("ended_by", ["return", "/disconnect"])
def test_late_work_on_an_ended_connection_does_not_reach_the_next_one(
        server, boot, ended_by):
    """hivemind-core answers a QUERY on a worker thread, which can send on the
    connection or close it after the satellite left."""
    def late_work():
        old.send(HiveMessage(HiveMessageType.BUS, Message("speak", {"utterance": "late"})))
        old.disconnect(1011, "internal error")

    kitchen = boot("kitchen")
    kitchen.connect(handshake_max_retries=0)
    old = HiveMindHttpHandler.registry.get("kitchen-key")
    _lose_power(kitchen)
    if ended_by == "/disconnect":
        _post(kitchen, "/disconnect")
        late_work()
    kitchen = boot("kitchen")
    kitchen.connect(handshake_max_retries=0)
    if ended_by == "return":
        late_work()

    _ask(server, kitchen, "after")
    assert kitchen.heard == ["answer to after"]


def test_a_crash_in_the_handshake_counts_as_one_failure(server, boot):
    """hivemind-core refuses an access key after some failed handshakes."""
    kitchen = boot("kitchen")
    kitchen.connect(handshake_max_retries=0)
    connection = HiveMindHttpHandler.registry.get("kitchen-key")
    _lose_power(kitchen)
    connection.noise_handshake, connection.noise_transport = object(), None

    with patch.object(server.hm_protocol, "_record_handshake_failure") as failure:
        _post(kitchen, "/disconnect")

    failure.assert_called_once_with(connection)


@pytest.mark.parametrize("ended_by", ["return", "/disconnect"])
def test_the_end_of_a_connection_clears_its_redis_session(redis_server, boot, ended_by):
    """A frame that stays in Redis breaks the handshake of the next connection."""
    kitchen = boot("kitchen")
    kitchen.connect(handshake_max_retries=0)
    request = _ask(redis_server, kitchen, "before")
    _lose_power(kitchen)
    redis_server.emit_on_bus(request.reply("speak", {"utterance": "nobody polls this"}))
    if ended_by == "/disconnect":
        assert _post(kitchen, "/disconnect") == {"status": "Disconnected"}
        assert not HiveMindHttpHandler.redis_state.is_connected("kitchen-key")

    kitchen = boot("kitchen")
    kitchen.connect(handshake_max_retries=0)

    _ask(redis_server, kitchen, "after")
    assert kitchen.heard == ["answer to after"]


@pytest.mark.parametrize("ended_by", ["return", "/disconnect"])
def test_a_failed_redis_call_does_not_leave_a_dead_client_in_the_core(
        redis_server, boot, ended_by):
    kitchen = boot("kitchen")
    kitchen.connect(handshake_max_retries=0)
    before = _ask(redis_server, kitchen, "before")
    _lose_power(kitchen)

    redis = HiveMindHttpHandler.redis_state
    with patch.object(redis, "disconnect", side_effect=ConnectionError) as failed:
        if ended_by == "/disconnect":
            assert _post(kitchen, "/disconnect") == {"error": "Disconnection failed"}
            assert before.context["source"] not in redis_server.hm_protocol.clients
        else:
            assert _post(kitchen, "/connect") == {"status": "Connected"}
    failed.assert_called_once()
    _post(kitchen, "/disconnect")

    kitchen = boot("kitchen")
    kitchen.connect(handshake_max_retries=0)
    after = _ask(redis_server, kitchen, "after")
    assert after.context["source"] == before.context["source"]
    redis_server.emit_on_bus(before.reply("speak", {"utterance": "late answer"}))
    deadline = time.monotonic() + 10
    while "late answer" not in kitchen.heard and time.monotonic() < deadline:
        time.sleep(0.05)
    assert kitchen.heard == ["answer to after", "late answer"]
