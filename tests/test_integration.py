"""End-to-end tests: run the real server over TLS and talk to it with ssl."""

import datetime
import hashlib
import json
import socket
import ssl
import subprocess
import sys
import threading
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

ROOT = Path(__file__).resolve().parent.parent


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def server():
    port = free_port()
    proc = subprocess.Popen(
        [sys.executable, "-m", "asgi_gemini", "tests.apps:app",
         "--port", str(port), "--root-path", "", "--lifespan", "on"],
        cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    stderr_lines = []
    ready = threading.Event()

    def watch():
        for line in proc.stderr:
            stderr_lines.append(line)
            if "Listening on" in line:
                ready.set()

    threading.Thread(target=watch, daemon=True).start()
    if not ready.wait(15):
        proc.kill()
        pytest.fail("Server did not start:\n" + "".join(stderr_lines))
    yield port
    proc.terminate()
    proc.wait(10)


@pytest.fixture(scope="module")
def client_cert(tmp_path_factory):
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "tester")])
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name).issuer_name(name).public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .sign(key, hashes.SHA256())
    )
    folder = tmp_path_factory.mktemp("cert")
    cert_path, key_path = folder / "cert.pem", folder / "key.pem"
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ))
    der = cert.public_bytes(serialization.Encoding.DER)
    return str(cert_path), str(key_path), der


def request(port, line, cert=None, sni="localhost"):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    if cert:
        context.load_cert_chain(cert[0], cert[1])
    data = b""
    with socket.create_connection(("127.0.0.1", port), timeout=10) as raw:
        with context.wrap_socket(raw, server_hostname=sni) as tls:
            tls.sendall(line.encode() + b"\r\n")
            while True:
                try:
                    chunk = tls.recv(65536)
                except ssl.SSLEOFError:
                    break
                if not chunk:
                    break
                data += chunk
    header, _, body = data.partition(b"\r\n")
    return header.decode(), body


def test_scope_over_tls(server, client_cert):
    url = f"gemini://localhost:{server}/scope?caf%C3%A9"
    header, body = request(server, url, cert=client_cert)
    assert header == "20 application/json"
    scope = json.loads(body)
    assert scope["url"] == url
    assert scope["path"] == "/scope"
    assert scope["query"] == "caf%C3%A9"
    assert scope["netloc"] == f"localhost:{server}"
    assert scope["client"][0] == "127.0.0.1"
    assert scope["server"] == ["127.0.0.1", server]
    assert scope["server_name"] == "localhost"
    assert scope["asgi"]["spec_version"] == "1.0"
    assert scope["state"] == {"greeting": "hi from lifespan"}
    assert scope["client_cert_sha256"] == hashlib.sha256(client_cert[2]).hexdigest()


def test_no_client_cert(server):
    _, body = request(server, "gemini://localhost/scope")
    assert json.loads(body)["client_cert_sha256"] is None


def test_streamed_body(server):
    assert request(server, "gemini://localhost/stream") == ("20 text/plain", b"one two three")


def test_large_body_with_backpressure(server):
    header, body = request(server, "gemini://localhost/big")
    assert header == "20 application/octet-stream"
    assert len(body) == 160 * 65536 + 3
    assert body.endswith(b"END")


@pytest.mark.parametrize(
    "path, expected",
    [
        ("/input", "10 Your name?"),
        ("/missing", "51 Not found"),
        ("/bad-meta", "42 Internal server error"),
        ("/crash", "42 Internal server error"),
        ("/nothing", "42 Internal server error"),
    ],
)
def test_status_only_responses(server, path, expected):
    assert request(server, f"gemini://localhost{path}") == (expected, b"")


def test_malformed_request(server):
    assert request(server, "not a url") == ("59 Malformed request", b"")


def test_server_survives_abrupt_disconnect(server):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    with socket.create_connection(("127.0.0.1", server)) as raw:
        with context.wrap_socket(raw, server_hostname="localhost") as tls:
            tls.sendall(b"gemini://localhost/big\r\n")
            tls.recv(10)
    assert request(server, "gemini://localhost/stream")[0] == "20 text/plain"


def test_server_runs_outside_main_thread():
    port = free_port()
    proc = subprocess.Popen(
        [sys.executable, "tests/threaded_server.py", str(port)],
        cwd=ROOT, stderr=subprocess.PIPE, text=True,
    )
    try:
        for line in proc.stderr:
            if "Listening on" in line:
                break
        else:
            pytest.fail("threaded server did not start")
        assert request(port, "gemini://localhost/") == ("20 text/plain", b"from a thread")
    finally:
        proc.kill()
        proc.wait(10)
