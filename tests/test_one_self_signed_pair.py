"""Two listeners that start together, or one that is killed, leave one pair.

The other process stops before each of its file operations in turn, so the
tests need no load and no luck.
"""
import multiprocessing
import os
import ssl
import sys
import threading
from pathlib import Path

import pytest

from hivemind_http_protocol import HiveMindHttpProtocol

fork = pytest.mark.skipif(sys.platform == "win32", reason="uses fork")


def _create(directory):
    """Create the pair, and return the bytes that this caller can use."""
    cert, key = HiveMindHttpProtocol.create_self_signed_cert(str(directory), "own")
    ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_cert_chain(cert, key)
    return Path(cert).read_bytes(), Path(key).read_bytes()


def _create_with_stop(directory, number, stop):
    """Create the pair, and call ``stop`` before write operation ``number``."""
    seen = []

    def hook(event, args):
        if event == "os.rename" or event == "open" and args[2] & os.O_CREAT:
            if str(directory) in str(args[0]):
                seen.append(event)
                if len(seen) == number:
                    stop()

    sys.addaudithook(hook)
    _create(directory)
    os._exit(0 if len(seen) < number else 1)


def _start(directory, number, stop):
    process = multiprocessing.get_context("fork").Process(
        target=_create_with_stop, args=(directory, number, stop), daemon=True)
    process.start()
    return process


@fork
def test_a_start_after_a_kill_has_a_pair(tmp_path):
    for number in range(1, 20):
        directory = tmp_path / str(number)
        process = _start(directory, number, lambda: os._exit(9))
        process.join(30)
        cert, key = _create(directory)
        if process.exitcode == 0:  # there were fewer operations
            assert number > 2
            return
        assert process.exitcode == 9
    pytest.fail("the process never came to its end")


@fork
def test_two_processes_use_one_pair(tmp_path):
    context = multiprocessing.get_context("fork")
    for number in range(1, 20):
        directory = tmp_path / str(number)
        stopped, go_on = context.Event(), context.Event()
        process = _start(directory, number, lambda: (stopped.set(), go_on.wait(30)))
        while process.is_alive() and not stopped.wait(0.05):
            pass
        used = []

        def second():
            try:
                used.append(_create(directory))
            except Exception as error:
                used.append(error)

        thread = threading.Thread(target=second)
        thread.start()
        thread.join(0.5)  # enough to finish when nothing makes it wait
        go_on.set()
        thread.join(30)
        process.join(30)

        assert used == [_create(directory)], f"stopped before operation {number}"
        if not stopped.is_set():
            assert number > 2 and process.exitcode == 0
            return
    pytest.fail("the process never came to its end")


def test_an_old_new_file_does_not_go_to_the_key_of_the_operator(tmp_path):
    _create(tmp_path / "other")
    old = (tmp_path / "other" / "own.crt").read_bytes()
    own = tmp_path / "own.key"
    _create(tmp_path / "third")
    own.write_bytes((tmp_path / "third" / "own.key").read_bytes())
    before = own.read_bytes()
    (tmp_path / "own.crt.new").write_bytes(old)

    with pytest.raises(FileNotFoundError, match="own.crt does not"):
        _create(tmp_path)

    assert own.read_bytes() == before
    assert not (tmp_path / "own.crt").exists()


def test_two_files_of_the_operator_get_no_lock_file(tmp_path):
    _create(tmp_path / "other")
    for name in ("own.crt", "own.key"):
        (tmp_path / name).write_bytes((tmp_path / "other" / name).read_bytes())

    _create(tmp_path)

    assert sorted(p.name for p in tmp_path.iterdir()) == ["other", "own.crt", "own.key"]
