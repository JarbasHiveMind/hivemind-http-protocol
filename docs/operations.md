# Operations

<!-- agent-hint
covers: TLS, the poll interval, queue limits, a satellite that returns, several replicas with Redis and known limits
source: hivemind_http_protocol/__init__.py, hivemind_http_protocol/_self_signed.py, pyproject.toml
generated: no
verify: python3 docs/check_examples.py
see: ../README.md
-->

This page is for the operator of a hivemind-core server.
The config keys are in the [README](../README.md#configuration).

## TLS

Set `ssl` to `true`.
The listener reads `<cert_dir>/<cert_name>.crt` and `<cert_dir>/<cert_name>.key`.
Give `cert_dir` as an absolute path, because the plugin does not expand `~`.

| Files on disk | Result |
| :--- | :--- |
| Both | The listener uses them. |
| None | The plugin writes a self-signed certificate and its key. |
| Only one | The listener does not start. The log names the two paths. |
| A file or a link that it cannot read | The listener does not start. The log names the path. |

The self-signed certificate has these properties:

- an RSA key of 2048 bits, with a validity of 3650 days
- the host name as its common name, and no `subjectAltName`
- a key file that only its owner can read

`HiveMindHTTPClient` verifies the server certificate, so it does not accept this certificate.
For `https://`, give the plugin a certificate that the client trusts, with the server name in its `subjectAltName`.

The default paths are the same as those of hivemind-websocket-protocol, so the two listeners use one pair.
A `<cert_name>.lock` file in `cert_dir` lets one process at a time write the pair.

## Poll interval

Poll `/get_messages` and `/get_binary_messages` at least every 5 seconds.
After 6 seconds without a request, another client with the same access key can end the connection.

`HiveMindHTTPClient` calls your message handlers in its polling thread.
A handler that takes more than 6 seconds stops the polling for too long.
Do slow work in another thread.

## Queue limits

With the `memory` backend, the listener limits what it keeps for a client that does not poll.

- Each queue holds at most `max_undelivered` frames (256). A full queue drops its oldest frame.
- A queue that the client did not poll for `undelivered_ttl` seconds (300) is discarded at a later poll or queued frame.

Each drop writes a warning to the log.
A Noise session cannot continue after a lost frame: call `/disconnect`, then `/connect`.
Set `undelivered_ttl` much longer than the poll interval of your clients.

The `redis` backend does not use these two keys.
It uses `queue_ttl_s`.

## A satellite that returns

A satellite that loses power sends no `/disconnect`.
It connects again when its program starts and calls `connect()`.
This takes about 10 seconds or less, and you do not have to restart the server.

If `connect()` fails with `timed out waiting for HiveMind handshake`, stop the program of the satellite and start it again.
A late poll of the same satellite has the same effect as a second client, so one restart tells the two cases apart.
If it fails again, a second program can be using the same access key, for example another satellite with a copy of the settings.
Each satellite needs its own access key.
Stop the second program, or give it its own credentials:

1. Run `hivemind-core add-client` on the server. It prints a new access key, a
   new password and the node ID.
2. Put the access key and the password in the settings of the second program.
3. A new client can send no messages. Allow each message type that the program
   sends. These two types permit voice questions, here for the node ID 5:
   `hivemind-core allow-msg ovos.utterance.handle recognizer_loop:utterance 5`.
4. Start the second program with its new settings. Then stop the satellite that
   failed and start it again.

## Several replicas

The `redis` backend shares some state between replicas: the connected flag, the reply queues and the connection nonce.
It does not share the Noise session.
The replica that did the handshake is the only one that can read the frames of the client.
With the `memory` backend, all requests of one client must thus reach the same replica.
With the `redis` backend, a poll that reaches another replica still gets the replies of the client.
`/connect`, `/send_message` and `/disconnect` of one client must still reach the same replica.
A replica also does not see the requests that another replica received.
It can take a live client for dead, and then the next `/connect` with the same access key ends the connection of that client.
All requests of one client must thus reach the same replica with each backend.

Configure the reverse proxy for this.
`HiveMindHTTPClient` does not keep cookies, so do not route it by the `hivemind_http_replica` cookie.
Route it by the `authorization` query argument, which is the same in all its requests, or by its source address.

Install the extra:

```bash
uv pip install --prerelease=allow "hivemind-http-protocol[redis]"
```

Then set the backend:

```json
{
  "network_protocol": {
    "hivemind-http-plugin": {
      "port": 5679,
      "session_backend": "redis",
      "session_redis_url": "redis://redis:6379/0"
    }
  }
}
```

The plugin takes the Redis address from the first of these sources that has a value:

1. `session_redis_url`
2. `redis_url`
3. `HIVEMIND_HTTP_REDIS_URL`
4. `REDIS_URL`
5. the database block of `server.json`, when its module is `hivemind-redis-db-plugin`

Without an address, the listener does not start.

The default key prefix is `hivemind-http`.
When the `hivemind-redis-db-plugin` database block has `index_prefix` or `prefix`, the default is `<that value>:hivemind-http`.

## Known limits

| Limit | What to do | Issue |
| :--- | :--- | :--- |
| Two clients with one access key disturb each other. | Give each client its own key. | [#83](https://github.com/JarbasHiveMind/hivemind-http-protocol/issues/83) |
| With Redis, a client that lost power can return on another replica while a frame waits for it. Its first `connect()` then fails. | Connect again. | [#84](https://github.com/JarbasHiveMind/hivemind-http-protocol/issues/84) |
| A stored password that is too weak gives status 500 and no reason. | Read the server log, and give the client a stronger password. | [#87](https://github.com/JarbasHiveMind/hivemind-http-protocol/issues/87) |

---
[← Architecture](architecture.md) · [Home](index.md)
