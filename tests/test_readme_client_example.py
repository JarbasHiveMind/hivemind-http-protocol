"""The README client example runs on a machine with no identity file."""
import re
import time
from pathlib import Path
from unittest.mock import patch

from hivemind_bus_client.http_client import HiveMindHTTPClient

README = Path(__file__).parents[1] / "README.md"


def test_readme_client_example(monkeypatch, tmp_path):
    for name in ("HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME"):
        monkeypatch.setenv(name, str(tmp_path))
    monkeypatch.setattr(time, "sleep", lambda seconds: None)
    code, = re.findall(r"```python\n(.*?)```", README.read_text(), re.S)
    scope = {}
    # the network calls are replaced; the constructor and its polling thread are real
    with patch.multiple(HiveMindHTTPClient, connect=lambda self: None,
                        emit=lambda self, message: None,
                        disconnect=lambda self: None):
        exec(code, scope)
    client = scope["client"]
    client.shutdown()
    # an identity that refuses to create the shared file cannot keep the server key
    assert not client.identity.refuses_to_create_shared
