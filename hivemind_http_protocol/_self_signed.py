"""Writes a certificate and its key as one pair, once for all processes."""
import os
import ssl
from contextlib import contextmanager
from os.path import exists, splitext
from typing import Callable, Iterator, Tuple

try:
    import fcntl
except ImportError:  # Windows
    fcntl = None
    import msvcrt


@contextmanager
def _locked(path: str) -> Iterator[None]:
    """Hold a lock between processes. The operating system releases it when
    the process ends, also when it is killed. The file stays."""
    with open(path, "ab") as f:
        if fcntl is not None:
            fcntl.flock(f, fcntl.LOCK_EX)
            yield
        else:
            f.seek(0)
            msvcrt.locking(f.fileno(), msvcrt.LK_LOCK, 1)
            try:
                yield
            finally:
                f.seek(0)
                msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)


def _is_pair(cert_path: str, key_path: str) -> bool:
    try:
        # the empty password prevents a prompt for an encrypted key
        ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_cert_chain(
            cert_path, key_path, password="")
    except ssl.SSLError:
        return False
    return True


def write_pair_once(cert_path: str, key_path: str,
                    generate: Callable[[], Tuple[bytes, bytes]]) -> None:
    """Write the certificate and the key of ``generate`` when both are missing.

    hivemind-websocket-protocol and hivemind-http-protocol share these paths
    by default, so the lock file and the ``.new`` names are the same in both.

    Raises:
        FileNotFoundError: only one of the two files exists. Nothing is
            written: a new pair would replace the file of the operator.
    """
    new_cert, new_key = cert_path + ".new", key_path + ".new"

    def one_of_the_operator() -> bool:
        # The renames below give the key its name first, and the new
        # certificate exists until it has its name. So the order of these
        # checks makes the answer safe without the lock.
        if exists(cert_path):
            return not exists(key_path)
        return exists(key_path) and not exists(new_cert) and not exists(cert_path)

    def error() -> FileNotFoundError:
        present, missing = ((cert_path, key_path) if exists(cert_path)
                            else (key_path, cert_path))
        return FileNotFoundError(
            f"{present} exists, but {missing} does not. Add the missing "
            f"file, or move the other one away to get a new self-signed "
            f"certificate.")

    if exists(cert_path) and exists(key_path):
        return
    if one_of_the_operator():
        raise error()
    with _locked(splitext(cert_path)[0] + ".lock"):
        if exists(cert_path) and exists(key_path):
            return  # another process wrote them
        if one_of_the_operator():
            raise error()
        if exists(key_path):  # a process was killed between the two renames
            if not _is_pair(new_cert, key_path):
                raise error()
            os.replace(new_cert, cert_path)
            return
        cert, key = generate()
        with open(new_cert, "wb") as f:
            f.write(cert)
        # a mode that is set after the creation is too late
        with open(os.open(new_key, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600),
                  "wb") as f:
            f.write(key)
        os.replace(new_key, key_path)
        os.replace(new_cert, cert_path)
