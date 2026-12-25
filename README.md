# hivemind-http-protocol

<!-- agent-hint
covers: what the plugin does, the install, the server.json block, the config keys and a Python client example
source: hivemind_http_protocol/__init__.py, hivemind_http_protocol/_self_signed.py, pyproject.toml
generated: no
verify: python3 docs/check_examples.py
see: docs/index.md
-->

This [hivemind-core](https://github.com/JarbasHiveMind/HiveMind-core) plugin adds an HTTP transport.
A satellite sends each message in a `POST` request and gets the replies by polling.
It holds no long-lived connection.
Use it where such a connection is not possible, for example behind an HTTP-only proxy.
For other cases, use the WebSocket transport of hivemind-core.

## Install

```bash
uv pip install --prerelease=allow hivemind-http-protocol
```

Run this in the environment that runs hivemind-core.
`--prerelease=allow` is necessary because the newest stable release, 0.0.1, uses port 5678 by default and does not read most of the keys below.

## Configuration

hivemind-core reads `~/.config/hivemind-core/server.json`.
Each key of `network_protocol` is one transport that starts.
The key of this plugin is its entry point name, `hivemind-http-plugin`.

```json
{
  "network_protocol": {
    "hivemind-websocket-plugin": {"host": "0.0.0.0", "port": 5678},
    "hivemind-http-plugin": {"host": "0.0.0.0", "port": 5679}
  }
}
```

- A file with a `network_protocol` block starts only the transports in that block. For HTTP only, remove the WebSocket line.
- When the file does not exist, the first `hivemind-core listen` writes it. The file then has the HTTP block if this package is installed.

Start the server:

```bash
hivemind-core listen
```

The log shows `HTTP listener started at port: 5679`.

These keys go in the `hivemind-http-plugin` block.
A key in the file has priority over its environment variable.

| Key | Default | Environment variable | Effect |
| :--- | :--- | :--- | :--- |
| `host` | `0.0.0.0` | | Bind address. |
| `port` | `5679` | | Listen port. |
| `ssl` | `false` | | Serve HTTPS. See [TLS](docs/operations.md#tls). |
| `cert_dir` | `<XDG data folder>/hivemind` | | Folder of the certificate and the key. |
| `cert_name` | `hivemind` | | Base name of the `.crt` and `.key` files. |
| `max_undelivered` | `256` | | `memory` backend: the frames that one queue holds. |
| `undelivered_ttl` | `300` | | `memory` backend: the seconds without a poll before a queue is discarded. |
| `session_backend` | `memory` | `HIVEMIND_HTTP_SESSION_BACKEND` | `memory` or `redis`. |
| `replica_id` | host name | `HIVEMIND_HTTP_REPLICA_ID` | Name of this replica in the answers. |
| `session_redis_url` | none | `HIVEMIND_HTTP_REDIS_URL`, `REDIS_URL` | `redis` backend: the Redis address. |
| `redis_url` | none | | Second name for `session_redis_url`. |
| `session_prefix` | `hivemind-http` | | `redis` backend: the prefix of the Redis keys. |
| `session_ttl_s` | `3600` | | `redis` backend: the seconds that a session lasts without a poll or a queued frame. |
| `queue_ttl_s` | `300` | | `redis` backend: the seconds that a queue lasts after the last frame enters it. |

## Python client example

The client is `HiveMindHTTPClient` from [hivemind-bus-client](https://github.com/JarbasHiveMind/hivemind-websocket-client).
Install it on the satellite:

```bash
uv pip install --prerelease=allow hivemind-bus-client
```

`--prerelease=allow` is necessary because the newest stable release does not accept the `app_name` that the example uses.

Add the client on the server first.
A client can send only the message types that you allow.

```bash
hivemind-core add-client --name my-app --access-key my-access-key \
  --password "my-long-and-unique-password" --allow speak:synth
```

```python
import time

from hivemind_bus_client.http_client import HiveMindHTTPClient, BinaryDataCallbacks
from hivemind_bus_client.identity import NodeIdentity
from hivemind_bus_client.message import HiveMessage, HiveMessageType
from ovos_bus_client.message import Message


class MyBinaryCallbacks(BinaryDataCallbacks):
    def handle_receive_tts(self, bin_data: bytes, utterance: str,
                           lang: str, file_name: str):
        print(f"received {len(bin_data)} bytes of TTS for: {utterance}")


client = HiveMindHTTPClient(
    key="my-access-key",
    password="my-long-and-unique-password",
    host="http://localhost",
    port=5679,
    identity=NodeIdentity(app_name="my-app"),
    bin_callbacks=MyBinaryCallbacks(),
)
client.connect()   # calls POST /connect and completes the handshake

client.emit(HiveMessage(HiveMessageType.BUS,
                        Message("speak:synth", {"utterance": "hello world"})))
time.sleep(10)     # a background thread polls for replies
client.disconnect()
```

- `identity` gives the application its own identity file. The client keeps the server key in it.
- The TTS callback runs only if the server has a binary protocol that answers `speak:synth`, such as [hivemind-audio-binary-protocol](https://github.com/JarbasHiveMind/hivemind-audio-binary-protocol).
- `emit()` raises `ConnectionAbortedError` if you did not call `connect()` first.
- Call `disconnect()` before the program ends. See [known limits](docs/operations.md#known-limits).

## Documentation

| Page | What you get there |
| :--- | :--- |
| [REST API](docs/api.md) | The five endpoints, their parameters and their answers. |
| [Architecture](docs/architecture.md) | How the requests become a HiveMind session. |
| [Operations](docs/operations.md) | TLS, queue limits, several replicas and known limits. |
| [HiveMind docs: transports](https://jarbashivemind.github.io/HiveMind-community-docs/server/transports/) | How HTTP compares with the other transports. |

## License

Apache-2.0. See [LICENSE.md](LICENSE.md).
