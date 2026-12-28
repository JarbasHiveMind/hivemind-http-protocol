# REST API

<!-- agent-hint
covers: the order of the calls, the five endpoints, their parameters, answers and headers
source: hivemind_http_protocol/__init__.py
generated: no
verify: python3 docs/check_examples.py
see: architecture.md
-->

This page is for the author of an HTTP client.
`HiveMindHTTPClient` from hivemind-bus-client makes all these calls for you.

## Order of the calls

1. `POST /connect`. hivemind-core puts a HELLO frame and a HANDSHAKE frame in the queue of the client.
2. Poll `GET /get_messages` and do the Noise handshake. Send each of your handshake messages with `POST /send_message`, as text. The [protocol specification](https://jarbashivemind.github.io/HiveMind-community-docs/developers/protocol-spec/) describes the handshake.
3. After the handshake, each frame in the two directions is a Noise transport frame. Send each one with `binary=1`. Read the replies from `GET /get_binary_messages`.
4. `POST /disconnect` before the client ends.

### A client that starts again

After a reboot, a client does these steps:

1. Call `/connect`. The answer can take 6 seconds, because the server first
   makes sure that the old connection is dead. Set the timeout of this request
   to 10 seconds or more. Send no other request with the same access key until
   the answer arrives. A poll during the wait keeps the old connection. If you
   send more `/connect` requests during the wait, the waits add up: 6 seconds
   for each request.
2. Poll `/get_messages` for the handshake messages, and do the handshake. If
   the old connection was dead, the server ended it and dropped its messages.
3. Poll `/get_binary_messages`. After the handshake, all messages arrive there.

`Connected` does not mean that you have a new connection.
If no handshake message arrives in 30 seconds, stop all requests and do the steps again from step 1.
If that fails too, look for a second client that uses the same access key.

## Request

Each request names the client with the `authorization` argument.
It is an argument in the query string or in the form body, not an HTTP header.
The value is the Base64 form of `useragent:access_key`, for example of `my-satellite:my-access-key`.
The first `:` separates the two parts.
No request carries the password: the client uses it in the Noise handshake.

| Endpoint | Method | Arguments |
| :--- | :--- | :--- |
| `/connect` | POST | `authorization` |
| `/disconnect` | POST | `authorization` |
| `/send_message` | POST | `authorization`, `message`, `binary` |
| `/get_messages` | GET | `authorization` |
| `/get_binary_messages` | GET | `authorization` |

### The `message` and `binary` arguments

- `message` is one HiveMessage in its wire form.
- `binary` set to `1`, `true` or `yes` says that `message` is a Noise transport frame in Base64. Use the standard alphabet with padding, without spaces.
- After the handshake, a `message` without `binary` closes the session, and the answer is status 500.

## Answers

Each answer is a JSON object.
Read the body and not only the status code: some errors have status 200.

| Endpoint | Status | Body |
| :--- | :--- | :--- |
| `/connect` | 200 | `{"status": "Connected"}` |
| `/connect` | 400 | `{"error": "Missing authorization"}` |
| `/connect` | 403 | `{"error": "Invalid authorization"}` |
| `/connect` | 500 | `{"error": "Connection failed"}` |
| `/disconnect` | 200 | `{"status": "Disconnected"}` |
| `/disconnect` | 200 | `{"error": "Already Disconnected"}` |
| `/disconnect` | 400 | `{"error": "Missing authorization"}` |
| `/disconnect` | 500 | `{"error": "Disconnection failed"}` |
| `/send_message` | 200 | `{"status": "message sent"}` |
| `/send_message` | 200 | `{"status": "buffered"}` |
| `/send_message` | 400 | `{"error": "Missing authorization"}` |
| `/send_message` | 400 | `{"error": "Missing message"}` |
| `/send_message` | 400 | `{"error": "Malformed binary frame"}` |
| `/send_message` | 403 | `{"error": "Invalid authorization"}` |
| `/send_message` | 409 | `{"error": "Client is not connected"}` |
| `/send_message` | 409 | `{"error": "No Noise session; reconnect and handshake"}` |
| `/send_message` | 500 | `{"error": "Message sending failed"}` |
| `/get_messages` | 200 | `{"status": "messages retrieved", "messages": [...]}` |
| `/get_messages` | 200 | `{"error": "Client is not connected"}` |
| `/get_messages` | 400 | `{"error": "Missing authorization"}` |
| `/get_messages` | 500 | `{"error": "Retrieving messages failed"}` |
| `/get_binary_messages` | 200 | `{"status": "messages retrieved", "b64_messages": [...]}` |
| `/get_binary_messages` | 200 | `{"error": "Client is not connected"}` |
| `/get_binary_messages` | 400 | `{"error": "Missing authorization"}` |
| `/get_binary_messages` | 500 | `{"error": "Retrieving messages failed"}` |

An empty access key gives `Missing authorization` with status 200.

What to do:

- **403**: the client database does not have the access key. For an unknown key the listener reads the database again, at most one time each second. A client that you add while the server runs can thus connect.
- **`buffered`**: the frame is one part of a large message. hivemind-core gets that message with its last part. The listener gives the same answer when hivemind-core drops a message that it cannot read. The server log reports a dropped message. Above a limit of such messages in one time window, the log gives only their count.
- **`Client is not connected`**: `/connect` was not called first, the server dropped the session, or a server with the `memory` backend restarted. Call `/connect` and do the handshake.
- **`No Noise session`**: this listener has no handshake for the client: a binary frame arrived before the handshake was complete. With the `redis` backend, the cause can also be a restart of the server, or a request that reached another replica than the handshake did (see [Several replicas](operations.md#several-replicas)). Call `/disconnect`, then `/connect`, and do the handshake.
- **500**: the server log gives the cause. An `authorization` value that does not decode to `useragent:access_key` gives this status. A stored password below the strength policy of hivemind-core does too ([#87](https://github.com/JarbasHiveMind/hivemind-http-protocol/issues/87)).

A poll removes the frames that it returns.
The list is empty when no frame waits.
The items of `b64_messages` are Base64 text.

## Headers

Each answer has the headers `X-HiveMind-HTTP-Replica` and `X-HiveMind-HTTP-Session-Backend`.
A successful `/connect` also sets the cookie `hivemind_http_replica`.
A client must reach one replica for the life of its session, with each session backend.
See [Several replicas](operations.md#several-replicas).

## Request size

The listener accepts a request body of 1 MiB at most.
`HiveMindHTTPClient` splits a large message into several frames, so each request stays below this size.

---
[Home](index.md) · [Architecture →](architecture.md)
