# Architecture

<!-- agent-hint
covers: the plugin load, the session flow, the connection object, the queues and the stop
source: hivemind_http_protocol/__init__.py, pyproject.toml
generated: no
verify: python3 docs/check_examples.py
see: operations.md
-->

This page shows how HTTP requests become a HiveMind session.

## Load

The package registers the entry point `hivemind-http-plugin` in the group `hivemind.network.protocol`.
Its class, `HiveMindHttpProtocol`, is a `NetworkProtocol` of [hivemind-plugin-manager](https://github.com/JarbasHiveMind/hivemind-plugin-manager).
hivemind-core makes one object with the config block of the plugin and calls `run()` on a thread.
`run()` makes a [Tornado](https://www.tornadoweb.org) application with five routes and starts its IOLoop.

## Session flow

```mermaid
sequenceDiagram
    participant S as Satellite
    participant L as HTTP listener
    participant C as hivemind-core
    S->>L: POST /connect
    L->>C: handle_new_client
    C-->>L: HELLO, HANDSHAKE (queued)
    L-->>S: Connected
    S->>L: GET /get_messages
    L-->>S: queued text frames
    S->>L: POST /send_message (handshake)
    L->>C: handle_message
    C-->>L: handshake reply (queued)
    S->>L: GET /get_messages
    L-->>S: handshake reply
    S->>L: POST /send_message (binary=1)
    L->>C: handle_message
    C-->>L: reply (queued)
    S->>L: GET /get_binary_messages
    L-->>S: Noise transport frames
    S->>L: POST /disconnect
    L->>C: handle_client_disconnected
```

## Connection object

HTTP has no socket that lasts, so the listener keeps a `HiveMindClientConnection` in memory for each access key.
The first `/connect` of a key makes it, and `/disconnect` or a disconnect from hivemind-core removes it.
With the `redis` backend, a `/send_message` for a connected key also makes one, on a replica that has none for that key.

- The connection name is `useragent::client_id::name`, with the id and the name from the client database.
- These permission fields come from the database row: `allowed_types`, `can_broadcast`, `can_propagate`, `can_escalate`, `is_admin`.
- The password of the row starts the Noise handshake, with the minimum strength that hivemind-core sets. A client without a password cannot complete a session. `hivemind-core add-client` makes a password when you give none.
- The connection has `polled` set, so hivemind-core sends each message in as few frames as it can.

Two clients with the same access key share one connection and its queues.
Give each client its own key ([#83](https://github.com/JarbasHiveMind/hivemind-http-protocol/issues/83)).

## Queues

The server cannot push to the client, so each frame waits for a poll.
Each access key has a text queue and a binary queue.

- Before the end of the handshake, the frames from hivemind-core are text. `/get_messages` returns them.
- After the handshake, each frame is a Noise transport frame. `/get_binary_messages` returns it in Base64.

A client must thus poll the two endpoints.
`HiveMindHTTPClient` polls both and then waits 1 second.

`RetentionQueue` is one queue and applies the [queue limits](operations.md#queue-limits).
`RetentionStore` holds the queues of one kind.
`ClientRegistry` holds the connections and the two stores, so a disconnect removes all three entries of a client.

## Session proof

`refuse_without_proof` runs first in each handler except the one of `/connect`.
It compares the [`proof` argument](api.md#the-proof-argument) with the Noise session of the connection.
The proof object of the Noise session remembers which counters the client used.
With the `redis` backend, the replica with a proven session writes two keys, and each accepted request renews them.
`holder` lasts as long as the session: while it exists, the other replicas refuse to poll, send or disconnect.
`in_use` lasts 15 seconds: when it is gone, a `/connect` on another replica replaces the session.
A refused request does not change the session or its queues.

## Stop

hivemind-core calls `stop()` when it shuts down.

- The listener closes its port.
- It gives the requests that run 2 seconds to end.
- It reports each client to hivemind-core as disconnected, and `run()` returns.

HTTP has no way to tell a client about the stop: the client learns it at its next request.
A Redis session stays, so another replica still knows the client.

---
[← REST API](api.md) · [Home](index.md) · [Operations →](operations.md)
