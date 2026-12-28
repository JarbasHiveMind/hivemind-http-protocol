# Architecture

<!-- agent-hint
covers: the plugin load, the session flow, the connection object, a client that connects again, the queues and the stop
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
The first `/connect` of a key makes it, and `/disconnect`, a disconnect from hivemind-core, or the check of the next `/connect` removes it (see [A client that connects again](#a-client-that-connects-again)).
With the `redis` backend, a `/send_message` for a connected key also makes one, on a replica that has none for that key.

- The connection name is `useragent::client_id::name`, with the id and the name from the client database.
- These permission fields come from the database row: `allowed_types`, `can_broadcast`, `can_propagate`, `can_escalate`, `is_admin`.
- The password of the row starts the Noise handshake, with the minimum strength that hivemind-core sets. A client without a password cannot complete a session. `hivemind-core add-client` makes a password when you give none.
- The connection has `polled` set, so hivemind-core sends each message in as few frames as it can.

Two clients with the same access key share one connection and its queues.
Give each client its own key ([#83](https://github.com/JarbasHiveMind/hivemind-http-protocol/issues/83)).

## A client that connects again

The server holds one connection for each access key.
A satellite that loses power sends no `/disconnect`, so its old connection is still there when it returns.
`ConnectHandler` finds out if that connection is alive.
It does this check only when `/connect` arrives:

- The old connection sent no request for 6 seconds: it is dead. The server ends
  it, drops its queued messages, and starts a new handshake.
- The old connection sent a request in the last 6 seconds: `/connect` waits
  until the old connection is silent for 6 seconds. If a poll or a
  `/send_message` with the same access key arrives during the wait, the server
  keeps the old connection, and `/connect` starts no handshake.

The server cannot see who sent the request that arrives during the wait.
It can come from another client, or from the satellite that waits.
A satellite must thus send no other request until `/connect` answers.

A satellite that returns keeps its session when it sends the same `session_id`
as before.

The code is `ConnectHandler.is_alive()` in `hivemind_http_protocol/__init__.py`.
Keep `LIVENESS_TIMEOUT` longer than the slowest poll interval that
[Operations](operations.md#poll-interval) permits.

The server cannot tell the requests of two clients with one access key apart.
While the first client polls, the second one gets no handshake and takes the
messages of the first one.
When the first client is silent for 6 seconds, a `/connect` of the second one
ends the first connection.

With the `redis` backend, each replica does this check for the connections that
it holds, and it knows only the requests that it received itself.
If the polls of a client reach another replica, its connection looks dead, and
a `/connect` can end it.
This check thus needs sticky sessions with each backend.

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

## Stop

hivemind-core calls `stop()` when it shuts down.

- The listener closes its port.
- It gives the requests that run 2 seconds to end.
- It reports each client to hivemind-core as disconnected, and `run()` returns.

HTTP has no way to tell a client about the stop: the client learns it at its next request.
A Redis session stays, so the next poll can reach another replica.
The client must then do the handshake again.

---
[← REST API](api.md) · [Home](index.md) · [Operations →](operations.md)
