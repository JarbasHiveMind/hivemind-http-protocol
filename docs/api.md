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

## Request

Each request names the client with the `authorization` argument.
It is an argument in the query string or in the form body, not an HTTP header.
The value is the Base64 form of `useragent:access_key`, for example of `my-satellite:my-access-key`.
The first `:` separates the two parts.
No request carries the password: the client uses it in the Noise handshake.

### The `proof` argument

The access key is not a secret, so it does not show that a request comes from the client that holds the session.
After the handshake, each request except `/connect` thus carries a `proof` argument in the query string.
The value is `<counter>.<mac>`.
HIVEMIND-TRANSPORT-1 §4.1 describes the key, the value and the rules, with a test vector.
In Python, `NoiseTransport.session_proof.sign("get_messages")` from hivemind-bus-client makes it.

- After the first correct proof, the session accepts only requests with a proof.
- The listener accepts each counter one time. A counter can arrive late, but less than 4096 behind the highest one.
- A client that never sends a proof keeps its session. Each party that knows its access key can then read its queue and end its session.

| Endpoint | Method | Arguments |
| :--- | :--- | :--- |
| `/connect` | POST | `authorization` |
| `/disconnect` | POST | `authorization`, `proof` |
| `/send_message` | POST | `authorization`, `proof`, `message`, `binary` |
| `/get_messages` | GET | `authorization`, `proof` |
| `/get_binary_messages` | GET | `authorization`, `proof` |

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
| `/connect` | 429 | `{"error": "connection_limit"}` |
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
Each endpoint except `/connect` can also answer 401 with `{"error": "Invalid session proof"}`.

What to do:

- **401**: the session needs a proof, and the request has none, a wrong one or one that was used before. The session does not change. A client that lost its session calls `/connect`.
- **429**: a session with proofs exists for the access key. End it with `/disconnect` and a proof, or connect again later.
- **403**: the client database does not have the access key. For an unknown key the listener reads the database again, at most one time each second. A client that you add while the server runs can thus connect.
- **`buffered`**: the frame is one part of a large message. hivemind-core gets that message with its last part. The listener gives the same answer when hivemind-core drops a message that it cannot read. The server log reports a dropped message. Above a limit of such messages in one time window, the log gives only their count.
- **`Client is not connected`**: call `/connect` and do the handshake.
- **`No Noise session`**: this listener has no handshake for the client. Call `/disconnect`, then `/connect`, and do the handshake.
- **500**: the server log gives the cause. An `authorization` value that does not decode to `useragent:access_key` gives this status. A stored password below the strength policy of hivemind-core does too ([#87](https://github.com/JarbasHiveMind/hivemind-http-protocol/issues/87)).

A poll removes the frames that it returns.
The list is empty when no frame waits.
The items of `b64_messages` are Base64 text.

## Headers

Each answer has the headers `X-HiveMind-HTTP-Replica` and `X-HiveMind-HTTP-Session-Backend`.
A successful `/connect` also sets the cookie `hivemind_http_replica`.

## Request size

The listener accepts a request body of 1 MiB at most.
`HiveMindHTTPClient` splits a large message into several frames, so each request stays below this size.

---
[Home](index.md) · [Architecture →](architecture.md)
