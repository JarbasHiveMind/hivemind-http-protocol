import asyncio
import dataclasses
import datetime
import json
import os
import os.path
import threading
import time
import uuid
from collections import deque
from os import makedirs
from os.path import join
from socket import gethostname
from typing import Any, Deque, Dict, List, Optional, Tuple, Union
from urllib.parse import quote

import pybase64
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from ovos_bus_client.session import Session
from ovos_utils.log import LOG
from ovos_utils.xdg_utils import xdg_data_home
from tornado import ioloop
from tornado import web
from tornado.httpserver import HTTPServer
from tornado.platform.asyncio import AnyThreadEventLoopPolicy

from hivemind_bus_client.message import HiveMessageType
try:
    from hivemind_core.config import get_server_config, runtime_password_min_bits
except ImportError:  # released hivemind-core without the helper
    import os

    def get_server_config():
        return {}

    def runtime_password_min_bits():
        return 0.0 if os.environ.get("HIVEMIND_DISABLE_PASSWORD_STRENGTH_CHECK", "").strip().lower() in ("1", "true", "yes", "on") else 40.0

from hivemind_core.protocol import (
    HiveMindListenerProtocol,
    HiveMindClientConnection,
    HiveMindNodeType
)
from hivemind_plugin_manager.protocols import ClientCallbacks
from hivemind_plugin_manager.protocols import NetworkProtocol
from poorman_handshake import PasswordHandShake

from hivemind_http_protocol._self_signed import write_pair_once


def _as_int(value: Any, default: int) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _redis_url_from_config(config: Dict[str, Any]) -> str:
    host = config.get("host")
    port = config.get("port", 6379)
    db = config.get("db", 0)
    if not host:
        return ""
    username = config.get("username")
    password = config.get("password")
    if username and password:
        auth = f"{quote(str(username), safe='')}:{quote(str(password), safe='')}@"
    elif password:
        auth = f":{quote(str(password), safe='')}@"
    else:
        auth = ""
    return f"redis://{auth}{host}:{port}/{db}"


def _redis_config_from_server() -> Dict[str, Any]:
    try:
        database = get_server_config().get("database", {})
    except Exception as exc:
        LOG.warning("Could not read HiveMind server database config: %s", exc)
        return {}
    module = database.get("module")
    config = database.get(module, {}) if module else {}
    if module != "hivemind-redis-db-plugin":
        return {}
    return dict(config)


def _redis_session_prefix_from_config(config: Dict[str, Any]) -> str:
    db_prefix = config.get("index_prefix") or config.get("prefix")
    if not db_prefix:
        return "hivemind-http"
    return f"{str(db_prefix).strip(':')}:hivemind-http"


#: Seconds that ``stop()`` waits for the requests that still run.
CLOSE_TIMEOUT = 2.0


@dataclasses.dataclass
class HiveMindHttpProtocol(NetworkProtocol):
    """
    HTTP handler for managing HiveMind client connections.

    Attributes:
        hm_protocol (Optional[HiveMindListenerProtocol]): The protocol instance for handling HiveMind messages.
    """
    config: Dict[str, Any] = dataclasses.field(default_factory=dict)
    hm_protocol: Optional[HiveMindListenerProtocol] = None
    callbacks: ClientCallbacks = dataclasses.field(default_factory=ClientCallbacks)

    _loop: Optional[ioloop.IOLoop] = dataclasses.field(default=None, init=False, repr=False)
    _server: Optional[HTTPServer] = dataclasses.field(default=None, init=False, repr=False)
    _stopped: bool = dataclasses.field(default=False, init=False, repr=False)
    _stop_lock: threading.Lock = dataclasses.field(
        default_factory=threading.Lock, init=False, repr=False)

    def stop(self) -> None:
        """Close the port and each connection, then let ``run()`` return.

        A client learns this at its next request, because HTTP has no way to
        tell it. Safe from any thread, before ``run()``, and more than once.
        """
        with self._stop_lock:
            if self._stopped:
                return
            self._stopped = True
            loop = self._loop
        if loop is not None:
            loop.add_callback(self._close_all)

    async def _close_all(self) -> None:
        try:
            self._server.stop()
            try:
                await asyncio.wait_for(self._server.close_all_connections(), CLOSE_TIMEOUT)
            except asyncio.TimeoutError:
                LOG.warning("some HTTP requests did not end before the stop")
            registry = HiveMindHttpHandler.registry
            for key, client in list(registry.clients.items()):
                registry.pop(key)
                # the core calls this at the end, and it would delete the
                # redis session, which the client can use on another replica
                client.disconnect = lambda *args, **kwargs: None
                try:
                    self.hm_protocol.handle_client_disconnected(client)
                except Exception:
                    LOG.exception(f"disconnect callbacks failed for {client.peer}")
                if HiveMindHttpHandler.redis_state is not None:
                    try:
                        HiveMindHttpHandler.redis_state.let_go(key)
                    except Exception as e:
                        LOG.warning(f"{client.peer} must wait to use another replica: {e}")
        finally:
            ioloop.IOLoop.current().stop()

    def run(self):
        LOG.debug(f"HTTP server config: {self.config}")
        asyncio.set_event_loop_policy(AnyThreadEventLoopPolicy())
        with self._stop_lock:
            if self._stopped:
                return
            self._loop = ioloop.IOLoop.current()
        HiveMindHttpHandler.hm_protocol = self.hm_protocol
        # TRANSPORT-1 §4 retention bound. Operator-tunable because the right
        # ceiling depends on how long a satellite may legitimately go quiet.
        HiveMindHttpHandler.registry = ClientRegistry(
            maxsize=int(self.config.get("max_undelivered", DEFAULT_MAX_UNDELIVERED)),
            ttl=float(self.config.get("undelivered_ttl", DEFAULT_UNDELIVERED_TTL)),
        )
        HiveMindHttpHandler.configure_session_state(self.config)

        ssl = self.config.get("ssl", False)
        cert_dir: str = self.config.get("cert_dir") or f"{xdg_data_home()}/hivemind"
        cert_name: str = self.config.get("cert_name") or "hivemind"
        host = self.config.get("host", "0.0.0.0")
        port = int(self.config.get("port", 5679))

        routes = [
            (r"/connect", ConnectHandler),
            (r"/disconnect", DisconnectHandler),
            (r"/send_message", SendMessageHandler),
            (r"/get_messages", GetMessagesHandler),
            (r"/get_binary_messages", GetBinMessagesHandler),
        ]
        application = web.Application(routes)
        if ssl:
            cert_file, key_file = self.create_self_signed_cert(
                cert_dir, cert_name)
            LOG.debug("Using SSL key at " + key_file)
            LOG.debug("Using SSL certificate at " + cert_file)
            ssl_options = {"certfile": cert_file, "keyfile": key_file}
            LOG.info(f"HTTPS listener started at port: {port}")
            self._server = application.listen(port, host, ssl_options=ssl_options,
                                              max_body_size=MAX_REQUEST_BODY_BYTES)
        else:
            LOG.info(f"HTTP listener started at port: {port}")
            self._server = application.listen(
                port, host, max_body_size=MAX_REQUEST_BODY_BYTES)

        self._loop.start()

    @staticmethod
    def create_self_signed_cert(
            cert_dir: str = f"{xdg_data_home()}/hivemind",
            name: str = "hivemind"
    ) -> Tuple[str, str]:
        """
        Create a self-signed certificate and key pair if they do not already exist.

        Args:
            cert_dir (str): The directory where the certificate and key will be stored.
            name (str): The base name for the certificate and key files.

        Returns:
            Tuple[str, str]: The paths to the created certificate and key files.

        Raises:
            FileNotFoundError: only one of the two files exists. Nothing is
                written: a new pair would replace the file of the operator.
        """
        cert_file = name + ".crt"
        key_file = name + ".key"
        cert_path = join(cert_dir, cert_file)
        key_path = join(cert_dir, key_file)
        makedirs(cert_dir, exist_ok=True)

        def generate() -> Tuple[bytes, bytes]:
            LOG.info("Generating self-signed SSL certificate")
            key = rsa.generate_private_key(public_exponent=65537, key_size=2048)

            subject = issuer = x509.Name([
                x509.NameAttribute(NameOID.COUNTRY_NAME, "PT"),
                x509.NameAttribute(NameOID.STATE_OR_PROVINCE_NAME, "Europe"),
                x509.NameAttribute(NameOID.LOCALITY_NAME, "Mountains"),
                x509.NameAttribute(NameOID.ORGANIZATION_NAME, "Jarbas AI"),
                x509.NameAttribute(NameOID.ORGANIZATIONAL_UNIT_NAME, "Powered by HiveMind"),
                x509.NameAttribute(NameOID.COMMON_NAME, gethostname()),
            ])
            now = datetime.datetime.now(datetime.timezone.utc)
            cert = (
                x509.CertificateBuilder()
                .subject_name(subject)
                .issuer_name(issuer)
                .public_key(key.public_key())
                # x509.random_serial_number() draws from the full 20-octet
                # range the RFC allows. The previous serial was a random
                # integer below 2000, so two hosts generating a certificate
                # collided roughly one time in two thousand, and a store
                # keyed on issuer and serial cannot hold both.
                .serial_number(x509.random_serial_number())
                .not_valid_before(now)
                .not_valid_after(now + datetime.timedelta(days=3650))
                .sign(key, hashes.SHA256())
            )

            return cert.public_bytes(serialization.Encoding.PEM), key.private_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PrivateFormat.TraditionalOpenSSL,
                encryption_algorithm=serialization.NoEncryption(),
            )

        write_pair_once(cert_path, key_path, generate)
        return cert_path, key_path


class ClientDatabaseSync:
    """Collapses concurrent ``db.sync()`` calls into one per ``debounce_s``.

    HTTP is request-oriented, so an unknown api-key would otherwise sync the
    database once per request rather than once per connection. One instance
    is shared by every handler, so the state is deliberately process-wide.

    A failing sync is remembered for the rest of the window and re-raised at
    the callers that arrive during it, rather than each of them retrying a
    database that has just proven unreachable.
    """

    def __init__(self, debounce_s: float = 1.0):
        self.debounce_s = debounce_s
        self._lock = threading.Lock()
        self._last_ts: Optional[float] = None
        self._last_error: Optional[Exception] = None

    def reset(self) -> None:
        with self._lock:
            self._last_ts = None
            self._last_error = None

    def sync(self, db: Any) -> None:
        with self._lock:
            now = time.monotonic()
            if self._last_ts is not None and now - self._last_ts < self.debounce_s:
                if self._last_error is not None:
                    raise self._last_error
                return
            self._last_ts = now
            try:
                db.sync()
            except Exception as exc:
                self._last_error = exc
                raise
            else:
                self._last_error = None


DEFAULT_MAX_UNDELIVERED = 256
DEFAULT_UNDELIVERED_TTL = 300.0


class RetentionQueue:
    """Per-client outbox with a documented retention bound.

    HIVEMIND-TRANSPORT-1 §4 lets an HTTP binding retain frames "until
    retrieved, until session close, or up to a documented retention bound".
    This is that bound, in two parts, because one alone does not close the
    hole:

    - ``maxsize`` caps a single client that connects and never polls. The
      oldest frame is dropped, not the newest: a client that resumes polling
      wants the current state of the conversation, and dropping the newest
      would make the outbox permanently stale.
    - ``ttl`` caps the *number of clients*. Without it an attacker mints one
      access key per request and leaves one small queue behind each time.
      Only a poll restarts the clock: a client that stops polling while
      frames keep arriving is swept like any other.

    Every drop is logged; a silently shortened stream is indistinguishable
    from a mesh routing bug.
    """

    def __init__(self, maxsize: int = DEFAULT_MAX_UNDELIVERED,
                 ttl: float = DEFAULT_UNDELIVERED_TTL) -> None:
        self.maxsize = maxsize
        self.ttl = ttl
        self.touched = time.monotonic()
        self._items: Deque[Union[bytes, str]] = deque()
        # Frames arrive from the agent bus thread and from worker threads
        # while request handlers drain, so every access takes this lock.
        self._lock = threading.Lock()

    def put(self, payload: Union[bytes, str], key: str = "") -> None:
        with self._lock:
            while len(self._items) >= self.maxsize:
                self._items.popleft()
                LOG.warning(f"undelivered queue full ({self.maxsize}), "
                            f"dropped the oldest frame for client {key}")
            self._items.append(payload)

    def drain(self) -> List[Union[bytes, str]]:
        with self._lock:
            self.touched = time.monotonic()
            items = list(self._items)
            self._items.clear()
            return items

    def is_stale(self) -> bool:
        return time.monotonic() - self.touched > self.ttl

    def __len__(self) -> int:
        with self._lock:
            return len(self._items)


class RetentionStore(Dict[str, RetentionQueue]):
    """The per-client outboxes, with expired clients swept out."""

    def __init__(self, maxsize: int = DEFAULT_MAX_UNDELIVERED,
                 ttl: float = DEFAULT_UNDELIVERED_TTL) -> None:
        super().__init__()
        self.maxsize = maxsize
        self.ttl = ttl
        self._lock = threading.RLock()

    def __missing__(self, key: str) -> RetentionQueue:
        # Indexing creates the outbox, as the defaultdict this replaced did.
        # queue_for() is still the way in from request handling, because it
        # sweeps stale clients first; this only keeps ``store[key]`` from
        # raising KeyError on a client that has not been written to yet.
        with self._lock:
            queue = RetentionQueue(self.maxsize, self.ttl)
            self[key] = queue
            return queue

    def queue_for(self, key: str) -> RetentionQueue:
        with self._lock:
            self.sweep()
            if key not in self:
                self[key] = RetentionQueue(self.maxsize, self.ttl)
            return self[key]

    def put(self, key: str, payload: bytes | str) -> None:
        """Append a frame to a client's outbox.

        Finding the outbox and appending to it happen under one hold of the
        store lock. A sweep or a disconnect on another thread cannot remove
        the outbox in between and leave the frame in a queue nobody reads.
        """
        with self._lock:
            self.queue_for(key).put(payload, key)

    def sweep(self) -> None:
        with self._lock:
            for key in [k for k, q in self.items() if q.is_stale()]:
                dropped = len(self.pop(key))
                LOG.warning(f"client {key} stopped polling for more than "
                            f"{self.ttl}s, dropped {dropped} undelivered frames")

    def pop(self, key: str, *default: Any) -> Any:
        with self._lock:
            return super().pop(key, *default)

    def clear(self) -> None:
        with self._lock:
            super().clear()


#: Tornado buffers a request body before any handler code runs, and its
#: default cap is 100 MB. A Noise transport frame carries at most 65000 bytes
#: of plaintext (about 87 KB once base64-encoded), and larger messages arrive
#: as several frames, so one request never legitimately needs more than this.
MAX_REQUEST_BODY_BYTES = 1 << 20

#: Values of the ``binary`` argument that mark a base64-encoded Noise frame.
BINARY_FLAG_VALUES = ("1", "true", "yes")


class ClientRegistry:
    """Connections and their pending messages, keyed by api_key.

    HTTP has no long-lived socket to hang a connection off, so a client
    outlives any single request and this state is shared by every handler.
    Tornado builds one handler per request, so an object owning the three
    collections says that plainly. It is the memory session backend; the
    redis backend replaces the queues and connected flag, while the
    HiveMindClientConnection cache stays local to each replica.

    ``pop`` drops all three together. The binary queue used to be left
    behind, and since ``messages_bin`` recreates it on read, the queue and
    its payloads survived for the life of the process.
    """

    def __init__(self, maxsize: int = DEFAULT_MAX_UNDELIVERED,
                 ttl: float = DEFAULT_UNDELIVERED_TTL):
        self.clients: Dict[str, HiveMindClientConnection] = {}
        self.undelivered = RetentionStore(maxsize, ttl)
        self.undelivered_bin = RetentionStore(maxsize, ttl)

    def __contains__(self, key: str) -> bool:
        return key in self.clients

    def get(self, key: str) -> Optional[HiveMindClientConnection]:
        return self.clients.get(key)

    def add(self, key: str, client: HiveMindClientConnection) -> None:
        self.clients[key] = client

    def pop(self, key: str) -> None:
        self.clients.pop(key, None)
        self.undelivered.pop(key, None)
        self.undelivered_bin.pop(key, None)

    def enqueue(self, key: str, payload: bytes | str, is_bin: bool) -> None:
        store = self.undelivered_bin if is_bin else self.undelivered
        store.put(key, payload)

    def messages(self, key: str) -> RetentionQueue:
        return self.undelivered.queue_for(key)

    def messages_bin(self, key: str) -> RetentionQueue:
        return self.undelivered_bin.queue_for(key)

    def clear(self) -> None:
        self.clients.clear()
        self.undelivered.clear()
        self.undelivered_bin.clear()


class RedisHttpSessionState:
    """Shared HTTP session state for multi-replica deployments.

    The HTTP protocol buffers outbound messages until the client polls for
    them. With multiple listener replicas, process memory is not enough: the
    request that sends a message and the request that polls for replies may
    land on different pods. This store keeps only the small pieces that need
    to cross replicas: the connected flag and the pending text/binary queues.
    """
    #: Seconds after its last accepted request in which a proven session is in
    #: use. Another replica refuses a /connect until then.
    IN_USE_S = 15
    process_id = uuid.uuid4().hex  # two listeners can share a replica_id

    def __init__(
            self,
            redis_url: str,
            prefix: str = "hivemind-http",
            session_ttl_s: int = 3600,
            queue_ttl_s: int = 300
    ):
        if not redis_url:
            raise ValueError("redis_url is required for Redis HTTP session state")
        try:
            import redis
        except ImportError as exc:
            raise RuntimeError(
                "Install hivemind-http-protocol[redis] or redis to use "
                "Redis HTTP session state"
            ) from exc
        self.client = redis.Redis.from_url(
            redis_url,
            decode_responses=True,
            socket_timeout=1.0,
            socket_connect_timeout=1.0,
        )
        self.prefix = prefix.strip(":") or "hivemind-http"
        self.session_ttl_s = session_ttl_s
        self.queue_ttl_s = queue_ttl_s

    def _key(self, key: str, suffix: str) -> str:
        return f"{self.prefix}:{suffix}:{key}"

    def connect(self, key: str, replica_id: str) -> None:
        value = json.dumps({"replica_id": replica_id, "ts": time.time()})
        self.client.setex(self._key(key, "session"), self.session_ttl_s, value)

    def touch(self, key: str) -> None:
        self.client.expire(self._key(key, "session"), self.session_ttl_s)
        # the nonce's lifetime must track the session's, otherwise it expires
        # out from under a live session on redis's independent clock and a
        # later cache-miss mints a new one mid-session (EXPIRE on a missing
        # key is a harmless no-op)
        self.client.expire(self._key(key, "nonce"), self.session_ttl_s)
        # without it, the other replicas serve the session with no proof
        self.client.expire(self._key(key, "holder"), self.session_ttl_s)

    def is_connected(self, key: str) -> bool:
        return bool(self.client.exists(self._key(key, "session")))

    def hold(self, key: str) -> None:
        """Say that this process has the session that proves its requests."""
        self.client.setex(self._key(key, "holder"), self.session_ttl_s, self.process_id)
        self.client.setex(self._key(key, "in_use"), self.IN_USE_S, self.process_id)

    def held_elsewhere(self, key: str) -> bool:
        """True while another process has a session that needs proofs."""
        return self.client.get(self._key(key, "holder")) not in (None, self.process_id)

    def in_use(self, key: str) -> bool:
        return bool(self.client.exists(self._key(key, "in_use")))

    def let_go(self, key: str) -> None:
        """Let another replica replace the session at once."""
        if not self.held_elsewhere(key):
            self.client.delete(self._key(key, "in_use"))

    def disconnect(self, key: str) -> None:
        if not self.held_elsewhere(key):  # else a leftover of this replica ends
            self.forget(key)

    def forget(self, key: str) -> None:
        self.client.delete(
            self._key(key, "holder"),
            self._key(key, "in_use"),
            self._key(key, "session"),
            self._key(key, "messages"),
            self._key(key, "bin_messages"),
            self._key(key, "nonce")
        )

    def get_nonce(self, key: str) -> Optional[str]:
        return self.client.get(self._key(key, "nonce"))

    def set_nonce(self, key: str, nonce: str) -> None:
        self.client.setex(self._key(key, "nonce"), self.session_ttl_s, nonce)

    def set_nonce_if_absent(self, key: str, nonce: str) -> str:
        """Atomically mint a nonce, first-writer-wins.

        Two replicas cache-missing on the same client's first-ever connect
        can both see no stored nonce; a plain read-then-write lets both
        ``set_nonce``, so the loser keeps serving under a nonce nobody else
        knows about. ``SET ... NX`` makes the write atomic, and the trailing
        ``GET`` always returns whichever value actually won the race.
        """
        redis_key = self._key(key, "nonce")
        self.client.set(redis_key, nonce, nx=True, ex=self.session_ttl_s)
        return self.client.get(redis_key) or nonce

    def enqueue(self, key: str, payload: str, is_bin: bool) -> None:
        if self.held_elsewhere(key):
            return  # a frame of another Noise session: the client cannot read it
        queue_key = self._key(key, "bin_messages" if is_bin else "messages")
        self.client.rpush(queue_key, payload)
        self.client.expire(queue_key, self.queue_ttl_s)
        self.touch(key)

    def drain(self, key: str, is_bin: bool) -> list:
        queue_key = self._key(key, "bin_messages" if is_bin else "messages")
        messages = []
        while True:
            payload = self.client.lpop(queue_key)
            if payload is None:
                break
            messages.append(payload)
        self.touch(key)
        return messages


class HiveMindHttpHandler(web.RequestHandler):
    """Base handler for HTTP requests."""
    hm_protocol = None
    replica_id = gethostname()
    session_backend = "memory"
    redis_state: Optional[RedisHttpSessionState] = None

    # In-process client connections and pending message queues (the
    # memory session backend, and the connection cache for the redis one)
    registry = ClientRegistry()
    db_sync = ClientDatabaseSync()

    @classmethod
    def configure_session_state(cls, config: Dict[str, Any]) -> None:
        backend = (
            config.get("session_backend")
            or os.environ.get("HIVEMIND_HTTP_SESSION_BACKEND")
            or "memory"
        ).strip().lower()
        cls.replica_id = str(
            config.get("replica_id")
            or os.environ.get("HIVEMIND_HTTP_REPLICA_ID")
            or gethostname()
        )
        if backend == "redis":
            redis_config = _redis_config_from_server()
            redis_url = (
                config.get("session_redis_url")
                or config.get("redis_url")
                or os.environ.get("HIVEMIND_HTTP_REDIS_URL")
                or os.environ.get("REDIS_URL")
                or _redis_url_from_config(redis_config)
                or ""
            )
            prefix = config.get("session_prefix")
            if not prefix:
                prefix = _redis_session_prefix_from_config(redis_config)
            cls.redis_state = RedisHttpSessionState(
                redis_url=redis_url,
                prefix=str(prefix),
                session_ttl_s=_as_int(config.get("session_ttl_s"), 3600),
                queue_ttl_s=_as_int(config.get("queue_ttl_s"), 300),
            )
            cls.session_backend = "redis"
            LOG.info("HTTP session state backend: redis")
        elif backend == "memory":
            cls.redis_state = None
            cls.session_backend = "memory"
            LOG.info("HTTP session state backend: memory")
        else:
            raise ValueError(f"Unsupported HTTP session backend: {backend}")

    def set_default_headers(self):
        self.set_header("X-HiveMind-HTTP-Replica", self.replica_id)
        self.set_header("X-HiveMind-HTTP-Session-Backend", self.session_backend)

    def mark_affinity(self):
        # Reverse proxies can use this cookie for sticky-session routing when
        # the memory backend is used. Redis-backed deployments do not need it,
        # but the header still makes routing visible during troubleshooting.
        self.set_cookie(
            "hivemind_http_replica",
            self.replica_id,
            httponly=True,
            samesite="Lax"
        )

    def mark_connected(self, key: str) -> None:
        if self.redis_state is not None:
            self.redis_state.connect(key, self.replica_id)

    def clear_connected(self, key: str) -> None:
        if self.redis_state is not None:
            self.redis_state.disconnect(key)
        self.registry.pop(key)

    def is_connected(self, key: str) -> bool:
        if key in self.registry:
            return True
        if self.redis_state is not None:
            return self.redis_state.is_connected(key)
        return False

    def refuse_second_session(self, key: str) -> bool:
        """Refuse a /connect while a session that needs proofs is in use."""
        client = self.registry.get(key)
        if self.redis_state is not None and self.redis_state.held_elsewhere(key):
            if not self.redis_state.in_use(key):
                if client is not None:
                    client.disconnect()
                self.redis_state.forget(key)
                return False
        else:
            transport = getattr(client, "noise_transport", None)
            if transport is None or not transport.session_proof.used:
                return False
        # not 200: the caller would wait for a handshake that never comes
        self.set_status(429)
        self.write({"error": "connection_limit"})
        return True

    def refuse_without_proof(self, key: str, operation: str) -> bool:
        """Refuse a request that another holder of the access key can send.

        The access key is not a secret. After the first request with a correct
        proof, the session accepts no request without one. A client that never
        sends a proof stays accepted, for clients older than the proof.
        """
        client = self.registry.get(key)
        transport = getattr(client, "noise_transport", None)
        # only from the query, as bytes: the proof signs the body
        proof = self.request.query_arguments.get("proof", [b""])[-1].decode("ascii", "replace")
        if self.redis_state is not None and self.redis_state.held_elsewhere(key):
            valid = False  # only the holder has the Noise session
        elif transport is None or not (proof or transport.session_proof.used):
            return False
        else:
            valid = transport.session_proof.verify(operation, self.request.body, proof)
        if valid:
            if self.redis_state is not None:
                self.redis_state.hold(key)
            return False
        # debug: whoever knows the key could fill the log
        LOG.debug(f"refused /{operation}: no valid session proof")
        self.set_status(401)
        self.set_header("WWW-Authenticate", "HiveMind-Session-Proof")
        self.write({"error": "Invalid session proof"})
        return True

    def enqueue_message(self, key: str, payload: Union[bytes, str], is_bin: bool) -> None:
        if is_bin:
            payload = pybase64.b64encode(payload).decode("utf-8")
        elif isinstance(payload, bytes):
            payload = payload.decode("utf-8")

        if self.redis_state is not None:
            self.redis_state.enqueue(key, payload, is_bin)
        else:
            self.registry.enqueue(key, payload, is_bin)

    def drain_messages(self, key: str, is_bin: bool) -> list:
        if self.redis_state is not None:
            return self.redis_state.drain(key, is_bin)

        queue = self.registry.messages_bin(key) if is_bin else self.registry.messages(key)
        return queue.drain()

    def reconnect_local_client(self, useragent: str, key: str) -> Optional[HiveMindClientConnection]:
        was_local = key in self.registry
        client = self.get_client(useragent, key)
        if client is not None and not was_local:
            self.hm_protocol.handle_new_client(client)
        return client

    def decode_auth(self):
        auth = self.get_argument("authorization", "")
        if not auth:
            self.set_status(400)
            return None, None
        userpass_encoded = bytes(auth, encoding="utf-8")
        userpass_decoded = pybase64.b64decode(userpass_encoded).decode("utf-8")
        return userpass_decoded.split(":", 1)

    def get_client(self, useragent, key, cache=True) -> Optional[HiveMindClientConnection]:
        if cache and key in self.registry:
            return self.registry.get(key)

        def do_disconnect(code=1000, reason=""):
            # Over a websocket the socket close reaches the core protocol
            # through on_close; here nothing closes, so tell the core the
            # client is gone (callbacks, peer table) before the session goes.
            # The core's own handle_client_disconnected ends by calling
            # client.disconnect(), i.e. this function again; popping the
            # registry entry first makes that second call a no-op instead
            # of recursing until RecursionError.
            was_registered = key in self.registry
            self.clear_connected(key)
            if not was_registered:
                return
            LOG.debug(f"disconnecting client {key} (code={code}, reason={reason!r})")
            try:
                self.hm_protocol.handle_client_disconnected(client)
            except Exception:
                LOG.exception(f"disconnect callbacks failed for client {key}")

        client = HiveMindClientConnection(
            key=key,
            disconnect=do_disconnect,
            send_msg=lambda payload, is_bin: self.enqueue_message(key, payload, is_bin),
            sess=Session(session_id="default"),  # will be re-assigned once client sends handshake
            name=useragent,
            hm_protocol=self.hm_protocol
        )
        # outbound frames wait in a bounded outbox until the client polls,
        # so hivemind-core must use as few frames per message as it can. Set
        # as an attribute: a core without the field ignores it
        client.polled = True
        user = self.hm_protocol.db.get_client_by_api_key(key)
        if not user:
            # the key may have been added since the last sync; refresh once
            # per debounce window and look again before rejecting. Syncing
            # first would let any unknown key drive a sync per request.
            self.db_sync.sync(self.hm_protocol.db)
            user = self.hm_protocol.db.get_client_by_api_key(key)
        if not user:
            LOG.error("Client provided an invalid Access key")
            self.hm_protocol.handle_invalid_key_connected(client)
            return None

        client.name = f"{useragent}::{user.client_id}::{user.name}"
        client.allowed_types = user.allowed_types
        # The WebSocket transport copies this too. Leaving it out let the
        # dataclass default (True) stand, so `hivemind-core blacklist-broadcast`
        # — a command whose only purpose is to set it False — was silently a
        # no-op over HTTP while being enforced over WebSocket. Two transports
        # into one node must reach the same admission decision for the same
        # database row.
        client.can_broadcast = user.can_broadcast
        client.can_propagate = user.can_propagate
        client.can_escalate = user.can_escalate
        client.is_admin = user.is_admin
        if user.password:
            # pre-shared password to derive aes_key
            client.pswd_handshake = PasswordHandShake(user.password, min_bits=runtime_password_min_bits())

        client.node_type = HiveMindNodeType.NODE  # TODO . placeholder

        if self.redis_state is not None:
            # The HiveMindClientConnection cache is local to each replica
            # (ClientRegistry docstring), but ``conn_nonce`` namespaces the
            # OVOS session_id (HIVEMIND-BRIDGE-1 §4). A cache miss on a
            # different replica minting a fresh nonce would make the same
            # client's same declared session resolve to a different
            # Layer-1 session per hop, so the nonce has to be shared too.
            stored_nonce = self.redis_state.get_nonce(key)
            if stored_nonce:
                client._conn_nonce = stored_nonce
            else:
                # first-connect race: another replica may be minting for the
                # same key at the same time, so the write has to be atomic
                # and this replica must adopt whichever nonce actually won
                client._conn_nonce = self.redis_state.set_nonce_if_absent(key, client.conn_nonce)

        if cache:
            self.registry.add(key, client)
        return client


class ConnectHandler(HiveMindHttpHandler):
    async def post(self):
        try:
            useragent, key = self.decode_auth()
            if not key:
                self.write({"error": "Missing authorization"})
                return

            if self.refuse_second_session(key):
                return

            was_local = key in self.registry
            client = self.get_client(useragent, key)
            if client is None:
                self.set_status(403)
                self.write({"error": "Invalid authorization"})
                return

            if not was_local:
                self.hm_protocol.handle_new_client(client)
            self.mark_connected(key)
            self.mark_affinity()
            self.write({"status": "Connected"})
        except Exception as e:
            LOG.error(f"Connection failed: {e}")
            self.set_status(500)
            self.write({"error": "Connection failed"})


class DisconnectHandler(HiveMindHttpHandler):
    async def post(self):

        try:
            useragent, key = self.decode_auth()
            if not key:
                self.write({"error": "Missing authorization"})
                return
            if self.refuse_without_proof(key, "disconnect"):
                return
            if key in HiveMindHttpHandler.registry:
                client = self.get_client(useragent, key)
                LOG.info(f"disconnecting client: {client.peer}")
                # Drop the cached connection even if the protocol callback
                # raises: a later /connect must run handle_new_client again
                # (HELLO and the handshake offer), not find a connection
                # whose Noise session is gone.
                try:
                    self.hm_protocol.handle_client_disconnected(client)
                finally:
                    self.clear_connected(key)
                self.write({"status": "Disconnected"})
            elif self.is_connected(key):
                # The client was connected on another replica. Clear the
                # shared session so subsequent polls stop finding it.
                self.clear_connected(key)
                self.write({"status": "Disconnected"})
            else:
                self.write({"error": "Already Disconnected"})
        except Exception as e:
            LOG.error(f"Disconnection failed: {e}")
            self.set_status(500)
            self.write({"error": "Disconnection failed"})


class SendMessageHandler(HiveMindHttpHandler):
    async def post(self):
        try:
            useragent, key = self.decode_auth()
            if not key:
                self.write({"error": "Missing authorization"})
                return
            if self.refuse_without_proof(key, "send_message"):
                return
            # refuse if connect wasnt called first. 409 rather than a bare
            # 200: a client that lost its session (a listener restart, a
            # session the listener dropped) must be able to tell "reconnect"
            # from "delivered" by the status alone.
            if not self.is_connected(key):
                self.set_status(409)
                self.write({"error": "Client is not connected"})
                return

            client = self.reconnect_local_client(useragent, key)
            if client is None:
                self.set_status(403)
                self.write({"error": "Invalid authorization"})
                return

            raw = self.get_argument("message", "")
            if not raw:
                self.set_status(400)
                self.write({"error": "Missing message"})
                return

            # A protocol v3 (Noise) session carries every post-handshake
            # message as a binary Noise transport frame. HTTP has no binary
            # opcode, so the client base64-encodes the frame and flags it
            # with ``binary=1``; here it is decoded back to the bytes that
            # ``HiveMindClientConnection.decode`` requires. Without the flag
            # the payload stays a str, the legacy path.
            binary = self.get_argument("binary", "").strip().lower() in BINARY_FLAG_VALUES
            if binary:
                if getattr(client, "noise_transport", None) is None:
                    # A frame with nothing to decrypt it: the session was
                    # lost (a restart on the memory backend, a dropped
                    # session), so the client must handshake again.
                    self.set_status(409)
                    self.write({"error": "No Noise session; reconnect and handshake"})
                    return
                try:
                    # validate=True: without it b64decode silently drops
                    # non-alphabet characters, so "%%%%" would decode to b""
                    # and slip past this 400 into client.decode()
                    message = pybase64.b64decode(raw, validate=True)
                except ValueError:
                    self.set_status(400)
                    self.write({"error": "Malformed binary frame"})
                    return
            else:
                message = raw

            message = client.decode(message)
            if message is None:
                # A chunk of a multi-frame Noise message: buffered for
                # reassembly, no HiveMessage yet. Do not dispatch None.
                self.write({"status": "buffered"})
                return
            if (
                    message.msg_type == HiveMessageType.BUS
                    and message.payload.msg_type == "recognizer_loop:b64_audio"
            ):
                LOG.info(f"Received {client.peer} sent base64 audio for STT")
            else:
                # the type at info; the envelope only at debug, and lazily:
                # a decrypted BUS message carries the user's words
                LOG.info("Received %s message: %s", client.peer, message.msg_type)
                LOG.debug("Received %s message: %s", client.peer, message)
            self.hm_protocol.handle_message(message, client)

            self.write({"status": "message sent"})
        except Exception as e:
            # the exception text can carry the payload (a decode error
            # quotes the offending bytes); the type is what an operator needs
            LOG.error(f"Message sending failed: {type(e).__name__}")
            LOG.debug("Message sending failed", exc_info=True)
            self.set_status(500)
            self.write({"error": "Message sending failed"})


class GetMessagesHandler(HiveMindHttpHandler):

    async def get(self):
        try:
            useragent, key = self.decode_auth()
            if not key:
                self.write({"error": "Missing authorization"})
                return

            if self.refuse_without_proof(key, "get_messages"):
                return
            # refuse if connect wasnt called first
            if not self.is_connected(key):
                self.write({"error": "Client is not connected"})
                return

            messages = self.drain_messages(key, is_bin=False)
            self.write({"status": "messages retrieved", "messages": messages})
        except Exception as e:
            LOG.error(f"Retrieving messages failed: {e}")
            self.set_status(500)
            self.write({"error": "Retrieving messages failed"})


class GetBinMessagesHandler(HiveMindHttpHandler):

    async def get(self):
        try:
            useragent, key = self.decode_auth()
            if not key:
                self.write({"error": "Missing authorization"})
                return

            if self.refuse_without_proof(key, "get_binary_messages"):
                return
            # refuse if connect wasnt called first
            if not self.is_connected(key):
                self.write({"error": "Client is not connected"})
                return

            messages = self.drain_messages(key, is_bin=True)
            self.write({"status": "messages retrieved", "b64_messages": messages})
        except Exception as e:
            LOG.error(f"Retrieving messages failed: {e}")
            self.set_status(500)
            self.write({"error": "Retrieving messages failed"})
