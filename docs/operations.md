# Operations

## When to use HTTP vs WebSocket

| Scenario | Recommended transport |
|---|---|
| Normal satellite or client | WebSocket (default) |
| Environment blocks long-lived TCP | HTTP |
| IoT device behind HTTP-only proxy | HTTP |
| Need TTS/STT binary streaming | WebSocket + audio-binary-protocol |

## Polling interval

The client library (`HiveMindHTTPClient`) handles polling internally. For custom
clients, poll `/get_messages` and `/get_binary_messages` every 1–5 seconds.
Polling too frequently wastes resources; polling too slowly increases response
latency.

Poll at least every 5 seconds. After 6 seconds without a request, another client
with the same access key can end the connection.

`HiveMindHTTPClient` calls your message handlers in its polling thread. A handler
that takes more than 6 seconds thus stops the polling for too long. Do slow work
in another thread.

## A satellite returns after a power loss

The satellite connects again when its program starts and calls `connect()`. This
takes about 10 seconds or less. You do not have to restart the server.

If `connect()` fails with `timed out waiting for HiveMind handshake`, stop the
program of the satellite and start it again. If it fails again, a second program
can be using the same access key, for example another satellite with a copy of
the settings. Each satellite needs its own access key. Stop the second program,
or give it its own credentials:

1. Run `hivemind-core add-client` on the server. It prints a new access key, a
   new password and the node ID.
2. Put the access key and the password in the settings of the second program.
3. A new client can send no messages. Allow each message type that the program
   sends. These two types permit voice questions, here for the node ID 5:
   `hivemind-core allow-msg ovos.utterance.handle recognizer_loop:utterance 5`.
4. Start the second program with its new settings. Then stop the satellite that
   failed and start it again.

## Multi-replica deployments

HTTP keeps a short-lived server session because replies are buffered until the
client polls for them. With the default `memory` backend, all requests for one
client must reach the same listener process. Before you run multiple HTTP
listener replicas:

- enable sticky sessions in the reverse proxy using the
  `hivemind_http_replica` cookie or `X-HiveMind-HTTP-Replica` header. Each
  session backend needs this.
- optional: configure Redis-backed HTTP session state, so that queued replies
  stay when a replica stops

Redis mode shares the connected flag and pending reply queues across replicas:

```json
{
  "network_protocol": {
    "hivemind-http-plugin": {
      "port": 5679,
      "session_backend": "redis",
      "session_redis_url": "redis://redis:6379/0",
      "session_prefix": "hivemind-http",
      "session_ttl_s": 3600,
      "queue_ttl_s": 300
    }
  }
}
```

When the listener already uses `hivemind-redis-db-plugin` for its client
database, `session_redis_url` may be omitted. The HTTP plugin derives the Redis
host, port, db, username, password, and a per-hub key prefix from the existing
server database config.

The same can be configured with environment variables:

| Variable | Purpose |
|---|---|
| `HIVEMIND_HTTP_SESSION_BACKEND=redis` | Enable shared HTTP state. |
| `HIVEMIND_HTTP_REDIS_URL=redis://...` | Optional override for the Redis connection URL. |
| `HIVEMIND_HTTP_REPLICA_ID=pod-name` | Optional value exposed in headers/cookie. |

Install the optional dependency when Redis mode is used:

```bash
pip install 'hivemind-http-protocol[redis]'
```

With protocol v3 the Noise session lives in the replica that performed the
handshake: the CipherStates are per connection and are not in redis. A client
must therefore reach the same replica for the life of its session (the
`hivemind_http_replica` cookie or the `X-HiveMind-HTTP-Replica` header), or
a frame routed to another replica is refused with `409 No Noise session`
and the client has to handshake again. Redis mode still shares the connected
flag and the reply queues; it does not make v3 sessions replica-independent.
A replica also does not see the requests that another replica received. It can
take a live client for dead, and then the next `/connect` with the same access
key ends the connection of that client.

## Port selection

The default WebSocket transport uses port `5678`. Use `5679` (or any other
available port) for the HTTP transport to avoid conflicts when running both:

```json
{
  "network_protocol": {
    "hivemind-websocket-plugin": {"port": 5678},
    "hivemind-http-plugin": {"port": 5679}
  }
}
```

## Authoring a transport plugin

See [hivemind-websocket-protocol: authoring a transport plugin](https://github.com/JarbasHiveMind/hivemind-websocket-protocol/blob/dev/docs/architecture.md#authoring-a-transport-plugin)
for the `NetworkProtocol` ABC and `pyproject.toml` entry-point registration pattern.
The MQTT transport in this same cluster is another concrete example.

---
[← Architecture](architecture.md) · [Home](../README.md)
