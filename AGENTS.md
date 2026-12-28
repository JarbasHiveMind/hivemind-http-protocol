# AGENTS.md: hivemind-http-protocol

This package is the HTTP network protocol plugin of hivemind-core.
hivemind-core loads it by the entry point `hivemind-http-plugin` in the group `hivemind.network.protocol`.

## Map

| Path | Content |
| :--- | :--- |
| `hivemind_http_protocol/__init__.py` | Plugin class, request handlers, queues, Redis session state |
| `hivemind_http_protocol/_self_signed.py` | Writes the certificate and its key as one pair |
| `hivemind_http_protocol/version.py` | Version. The release workflows write it |
| `tests/` | Unit and handler tests |
| `tests/e2e/` | Tests against a real HTTP listener, and the `hivescope` smoke test |
| `docs/` | User pages. `docs/check_examples.py` compares their tables with the code |
| `.github/workflows/` | Callers of the OpenVoiceOS/gh-automations workflows, and `conventional-label.yml`, which labels pull requests |

## Commands

```bash
uv venv .venv
uv pip install --python .venv/bin/python --prerelease=allow -e ".[test]"
.venv/bin/pytest tests -v                  # build-tests.yml
.venv/bin/python -m pytest tests/ --cov=hivemind_http_protocol   # coverage.yml
uvx ruff@0.15.22 check .                   # lint.yml, the ruff version of gh-automations
python3 docs/check_examples.py             # docs against the code
```

## Rules

- `README.md` holds exactly one `python` block, and it must run. `tests/test_readme_client_example.py` runs it with the network calls replaced.
- Each permission field that the plugin copies from the client row is in `tests/test_acl_parity.py`. When you add a field to the plugin, add it to that test too.
- The endpoint paths, argument names and answers are a public contract. `HiveMindHTTPClient` of hivemind-bus-client uses them. `tests/test_handlers.py`, `tests/test_noise_transport_frames.py` and `tests/e2e/` check them.
- A queue has a frame limit and a time limit (`tests/test_retention_bound.py`).
- `stop()` closes the port and reports each client as disconnected (`tests/test_stop.py`).
- The key file of a self-signed pair is not readable by other users, and an existing file of the operator stays (`tests/test_self_signed_cert.py`, `tests/test_one_self_signed_pair.py`).
- The lock file and the `.new` names in `_self_signed.py` must stay the same as in hivemind-websocket-protocol: the two listeners share the default paths.
- Do not edit `version.py`. A merge into `dev` publishes an alpha release (`release_workflow.yml`).
- Open a pull request against `dev`, with a conventional commit title (`conventional-label.yml`).
- `license_check.yml` checks the license of each dependency.
