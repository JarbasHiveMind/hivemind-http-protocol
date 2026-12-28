# hivemind-http-protocol documentation

<!-- agent-hint
covers: the reading order of the pages
source: hivemind_http_protocol/__init__.py
generated: no
verify: python3 docs/check_examples.py
see: ../README.md
-->

This plugin lets a satellite talk to hivemind-core with plain HTTP requests.
The install and the config keys are in the [README](../README.md).

| Page | What you get there |
| :--- | :--- |
| [REST API](api.md) | The order of the calls, the endpoints, their parameters and their answers. |
| [Architecture](architecture.md) | The session flow, the connection object, a client that connects again, the queues and the stop. |
| [Operations](operations.md) | TLS, the poll interval, queue limits, a satellite that returns, several replicas with Redis and known limits. |
