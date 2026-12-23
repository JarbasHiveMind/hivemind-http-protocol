"""An HTTP satellite loses power and connects again with the same access key.

Two real HTTP clients talk to a real listener in front of a real server. A
satellite that loses power sends no ``/disconnect``, so the listener still has
its old connection when it returns.
"""
import asyncio
import socket
import threading
import time

import pytest
from hivemind_bus_client.http_client import HiveMindHTTPClient
from hivemind_bus_client.identity import NodeIdentity
from hivescope import TopologyBuilder
from json_database import JsonStorage
from ovos_bus_client.message import Message
from ovos_bus_client.session import Session
from ovos_utils.fakebus import FakeBus
from tornado.ioloop import IOLoop

from hivemind_http_protocol import HiveMindHttpHandler, HiveMindHttpProtocol

PASSWORD = "returning-horse-battery-staple-92"
UTTERANCE = "recognizer_loop:utterance"


@pytest.fixture
def server():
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
        builder.stop_all()
        for name, value in saved.items():
            setattr(HiveMindHttpHandler, name, value)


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


@pytest.mark.xfail(strict=True, raises=ConnectionRefusedError,
                   reason="hivemind-http-protocol#77")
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
