# REST API Reference

All endpoints use HTTP `authorization` as a request parameter (not a header).
The value is Base64-encoded `useragent:access_key`.

Responses include `X-HiveMind-HTTP-Replica` and
`X-HiveMind-HTTP-Session-Backend` headers. With the default in-memory session
backend, clients or reverse proxies must keep one HTTP session on the same
replica. Redis-backed session state shares the replies between replicas, but a
client must still reach one replica for the life of its session. See
[Operations](operations.md#multi-replica-deployments).

## Authentication

```
authorization = base64("my-satellite:abc123apikey")
```

The `useragent` is the client's display name. The `access_key` is the API key
provisioned by `hivemind-core add-client`.

## Endpoints

### POST /connect

Register a client session on the server.

**Parameters:**
- `authorization` (string, required): Base64-encoded `useragent:access_key`.

**Responses:**
- `200 OK`: `{"status": "Connected"}`
- `400 Bad Request`: `{"error": "Missing authorization"}`. An empty access key gets the same body with `200`.
- `403 Forbidden`: `{"error": "Invalid authorization"}` when the access key is not known.
- `500 Internal Server Error`: `{"error": "Connection failed"}`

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

`Connected` does not mean that you have a new connection. If no handshake message
arrives in 30 seconds, stop all requests and do the steps again from step 1. If
that fails too, look for a second client that uses the same access key.

---

### POST /disconnect

Remove a client session from the server.

**Parameters:**
- `authorization` (string, required): Base64-encoded `useragent:access_key`.

**Responses:**
- `200 OK`: `{"status": "Disconnected"}`
- `200 OK`: `{"error": "Already Disconnected"}` when no session exists for that key.
- `400 Bad Request`: `{"error": "Missing authorization"}`. An empty access key gets the same body with `200`.
- `500 Internal Server Error`: `{"error": "Disconnection failed"}`

---

### POST /send_message

Send a HiveMessage to the server.

**Parameters:**
- `authorization` (string, required): Base64-encoded `useragent:access_key`.
- `message` (string, required): Encoded HiveMessage payload. On a protocol v3 (Noise) session this is one Noise transport frame, base64-encoded with the standard alphabet and padding (`validate=True` decoding: no whitespace, no urlsafe `-_`).
- `binary` (string, optional): `1`, `true` or `yes` marks `message` as a base64-encoded Noise transport frame. Absent otherwise.

**Responses:**
- `200 OK`: `{"status": "message sent"}`
- `200 OK`: `{"status": "buffered"}`. The server accepted a chunk of a multi-frame Noise message. It dispatches the message when the last frame arrives.
- `400 Bad Request`: `{"error": "Missing message"}`
- `400 Bad Request`: `{"error": "Malformed binary frame"}`. `binary` was set, but `message` is not valid base64.
- `403 Forbidden`: `{"error": "Invalid authorization"}`
- `409 Conflict`: `{"error": "Client is not connected"}` when `/connect` was not called first, when the server dropped the session, or when a server with the memory backend restarted. Call `/connect` again and redo the handshake.
- `409 Conflict`: `{"error": "No Noise session; reconnect and handshake"}`. A binary frame arrived before the handshake was complete. With the Redis backend, the cause can also be a restart of the server, or a request that reached another replica than the handshake did. Call `/connect` again and redo the handshake.
- `500 Internal Server Error`: `{"error": "Message sending failed"}`

Request bodies are capped at 1 MiB. A Noise transport frame carries at most 65000 bytes of plaintext, so larger messages arrive as several frames and no single request needs more.

---

### GET /get_messages

Poll for pending text messages from the server.

**Parameters:**
- `authorization` (string, required): Base64-encoded `useragent:access_key`.

**Responses:**
- `200 OK`: `{"status": "messages retrieved", "messages": ["<encoded_message1>", "<encoded_message2>"]}`
- `200 OK`: `{"error": "Client is not connected"}` when `/connect` was not called first.
- `400 Bad Request`: `{"error": "Missing authorization"}`. An empty access key gets the same body with `200`.
- `500 Internal Server Error`: `{"error": "Retrieving messages failed"}`

The `messages` list may be empty if no messages are pending. Clients should
poll at an appropriate interval (e.g. every 1–5 seconds).

---

### GET /get_binary_messages

Poll for pending binary messages from the server (for example, TTS audio).

**Parameters:**
- `authorization` (string, required): Base64-encoded `useragent:access_key`.

**Responses:**
- `200 OK`: `{"status": "messages retrieved", "b64_messages": ["<base64_message1>", "<base64_message2>"]}`
- `200 OK`: `{"error": "Client is not connected"}` when `/connect` was not called first.
- `400 Bad Request`: `{"error": "Missing authorization"}`. An empty access key gets the same body with `200`.
- `500 Internal Server Error`: `{"error": "Retrieving messages failed"}`

Binary payloads (e.g. TTS WAV data) are Base64-encoded in the response.

## Polling model

The HTTP transport is stateful on the server side: the server buffers outbound
messages per client session until the client polls `/get_messages` or
`/get_binary_messages`. Clients must `/connect` before sending or polling,
and `/disconnect` when done. Without `/connect`, the two poll endpoints answer `200` with
`{"error": "Client is not connected"}`, so a client must read the body and not only the
status code. `/send_message` answers `409`.

For real-time voice assistant use cases the WebSocket transport is preferred.
Use HTTP when persistent TCP connections are not available.

---
[Home](../README.md) · [Architecture →](architecture.md)
