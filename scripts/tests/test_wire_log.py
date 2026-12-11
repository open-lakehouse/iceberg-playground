"""Loopback tests for scripts/wire-log.py. Standard library only.

    python3 -I -m unittest discover -s scripts/tests -p 'test_*.py'
    python3 -I scripts/tests/test_wire_log.py

A fake upstream on 127.0.0.1 stands in for both Unity Catalog and RustFS and
records exactly what reached it. Every credential is a dummy value: no stack,
no network beyond loopback.
"""

from __future__ import annotations

import gzip
import http.client
import http.server
import importlib.util
import io
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.parse

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), os.pardir, "wire-log.py")
spec = importlib.util.spec_from_file_location("wire_log", SCRIPT)
wire_log = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wire_log)

REDACTED = wire_log.REDACTED
DUMMY_KEY_ID = "dummy-access-key-id"
DUMMY_SECRET = "dummy-secret-access-key"
DUMMY_SESSION = "dummy-session-token"
DUMMY_BEARER = "dummy-bearer-token"
DUMMY_CLIENT_SECRET = "dummy-client-secret"
DUMMY_SIGNATURE = "dummy-signature"
SECRETS = (DUMMY_KEY_ID, DUMMY_SECRET, DUMMY_SESSION, DUMMY_BEARER, DUMMY_CLIENT_SECRET, DUMMY_SIGNATURE)

REST_PREFIX = "/api/2.1/unity-catalog/iceberg"
REST_TABLE = REST_PREFIX + "/v1/catalogs/unity/namespaces/ns/tables/t"
REST_TOKENS = REST_PREFIX + "/v1/oauth/tokens"
REST_GZIP = REST_PREFIX + "/v1/config"
OBJECT = "/bucket/t/data/00000.parquet"
FORBIDDEN = "/bucket/other/data/00000.parquet"
OBJECT_BYTES = bytes(range(256)) * 16

LOAD_TABLE = {
    "metadata-location": "s3://bucket/t/metadata/00001.metadata.json",
    "metadata": {"format-version": 2, "table-uuid": "00000000-0000-0000-0000-000000000001"},
    "config": {
        "s3.access-key-id": DUMMY_KEY_ID,
        "s3.secret-access-key": DUMMY_SECRET,
        "s3.session-token": DUMMY_SESSION,
        "s3.session-token-expires-at-ms": "1765486800000",
        "client.region": "us-east-1",
        "client.refresh-credentials-endpoint": "v1/catalogs/unity/namespaces/ns/tables/t/credentials",
    },
    "storage-credentials": [
        {"prefix": "s3://bucket/t", "config": {"s3.access-key-id": DUMMY_KEY_ID, "s3.session-token": DUMMY_SESSION}}
    ],
}
COMMIT_FAILED = {
    "error": {"message": "Requirement failed: branch main has changed", "type": "CommitFailedException", "code": 409}
}
TOKEN_RESPONSE = {
    "access_token": DUMMY_BEARER,
    "token_type": "bearer",
    "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
    "expires_in": 3600,
}
GZIPPED_CONFIG = gzip.compress(json.dumps({"defaults": {}, "overrides": {"token": DUMMY_BEARER}}).encode())
ACCESS_DENIED = (
    "<?xml version='1.0' encoding='UTF-8'?><Error><Code>AccessDenied</Code><Message>Access Denied</Message>"
    f"<CanonicalRequest>GET\n{FORBIDDEN}\n\nx-amz-security-token:{DUMMY_SESSION}</CanonicalRequest></Error>"
).encode()


def read_chunked(rfile) -> bytes:
    chunks = []
    while True:
        size = int(rfile.readline().split(b";")[0].strip(), 16)
        if size == 0:
            rfile.readline()
            return b"".join(chunks)
        chunks.append(rfile.read(size))
        rfile.readline()


class FakeUpstream(http.server.BaseHTTPRequestHandler):
    """Unity Catalog and RustFS at once: answers by path, records every request."""

    protocol_version = "HTTP/1.1"
    seen: list = []

    def log_message(self, *args):
        pass

    def answer(self):
        if "chunked" in self.headers.get("Transfer-Encoding", ""):
            body = read_chunked(self.rfile)
        else:
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        FakeUpstream.seen.append({"method": self.command, "path": self.path, "headers": self.headers, "body": body})
        json_type = [("Content-Type", "application/json")]
        route = (self.command, urllib.parse.urlsplit(self.path).path)
        if route == ("GET", REST_TABLE):
            status, headers, data = 200, json_type, json.dumps(LOAD_TABLE).encode()
        elif route == ("POST", REST_TABLE):
            status, headers, data = 409, json_type, json.dumps(COMMIT_FAILED).encode()
        elif route == ("POST", REST_TOKENS):
            status, headers, data = 200, json_type, json.dumps(TOKEN_RESPONSE).encode()
        elif route == ("GET", REST_GZIP):
            status, headers, data = 200, json_type + [("Content-Encoding", "gzip")], GZIPPED_CONFIG
        elif route == ("PUT", OBJECT):
            status, headers, data = 200, [("ETag", '"dummy-etag"')], b""
        elif route == ("GET", OBJECT) and self.headers.get("Range") == "bytes=0-3":
            status, headers, data = 206, [("Content-Range", f"bytes 0-3/{len(OBJECT_BYTES)}")], OBJECT_BYTES[:4]
        elif route == ("GET", OBJECT):
            status, headers, data = 200, [], OBJECT_BYTES
        elif route == ("HEAD", OBJECT):
            status, headers, data = 200, [("Content-Length", str(len(OBJECT_BYTES)))], b""
        elif route == ("DELETE", OBJECT):
            status, headers, data = 204, [], b""
        elif route == ("GET", FORBIDDEN):
            status, headers, data = 403, [("Content-Type", "application/xml")], ACCESS_DENIED
        else:
            status, headers, data = 404, [], b""
        self.send_response(status)
        for name, value in headers:
            self.send_header(name, value)
        if self.command != "HEAD" and status != 204:
            self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if self.command != "HEAD" and status != 204:
            self.wfile.write(data)

    do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = answer  # noqa: N815


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class ProxyTest(unittest.TestCase):
    """Both proxies in front of the fake upstream, logging into memory."""

    def setUp(self):
        FakeUpstream.seen = []
        self.upstream = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FakeUpstream)
        threading.Thread(target=self.upstream.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        self.addCleanup(self.stop, self.upstream)
        port = self.upstream.server_address[1]
        self.log, self.out = io.StringIO(), io.StringIO()
        wire = wire_log.Wire(self.log, self.out)
        self.rest = self.proxy("rest", wire_log.Upstream("127.0.0.1", port, REST_PREFIX), wire)
        self.s3 = self.proxy("s3", wire_log.Upstream("127.0.0.1", port, ""), wire)

    def proxy(self, side, target, wire=None):
        server = wire_log.start_proxy(side, 0, target, wire or wire_log.Wire(self.log, self.out))
        self.addCleanup(self.stop, server)
        return server.server_address[1]

    @staticmethod
    def stop(server):
        server.shutdown()
        server.server_close()

    def send(self, port, method, path, body=None, headers=None, conn=None, **kwargs):
        own = conn is None
        conn = conn or http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        try:
            conn.request(method, path, body=body, headers=headers or {}, **kwargs)
            resp = conn.getresponse()
            return resp, resp.read()
        finally:
            if own:
                conn.close()

    def entries(self):
        return [json.loads(line) for line in self.log.getvalue().splitlines()]

    def lines(self):
        return self.out.getvalue().splitlines()

    def assertNoSecrets(self):
        for secret in SECRETS:
            self.assertNotIn(secret, self.log.getvalue(), "a credential reached the log")
            self.assertNotIn(secret, self.out.getvalue(), "a credential reached the output")

    # ---- Iceberg REST ----------------------------------------------------------------

    def test_rest_traffic_is_unchanged_and_only_the_log_is_redacted(self):
        headers = {"Authorization": f"Bearer {DUMMY_BEARER}", "X-Iceberg-Access-Delegation": "vended-credentials"}
        resp, data = self.send(self.rest, "GET", REST_TABLE, headers=headers)
        self.assertEqual(resp.status, 200)
        self.assertEqual(json.loads(data), LOAD_TABLE)  # the client still gets its credentials
        seen = FakeUpstream.seen[-1]
        self.assertEqual(seen["headers"]["Authorization"], f"Bearer {DUMMY_BEARER}")
        self.assertEqual(seen["headers"]["Host"], f"127.0.0.1:{self.rest}")  # as the client sent it

        [entry] = self.entries()
        summary = (entry["side"], entry["method"], entry["path"], entry["status"])
        self.assertEqual(summary, ("rest", "GET", REST_TABLE, 200))
        self.assertEqual(entry["headers"], {"x-iceberg-access-delegation": "vended-credentials"})
        config = entry["response"]["config"]
        for key in ("s3.access-key-id", "s3.secret-access-key", "s3.session-token"):
            self.assertEqual(config[key], REDACTED, key)
        for key in ("s3.session-token-expires-at-ms", "client.region", "client.refresh-credentials-endpoint"):
            self.assertEqual(config[key], LOAD_TABLE["config"][key], key)
        [scoped] = entry["response"]["storage-credentials"]
        self.assertEqual(scoped["prefix"], "s3://bucket/t")
        self.assertEqual(scoped["config"], {"s3.access-key-id": REDACTED, "s3.session-token": REDACTED})
        [line] = self.lines()
        self.assertRegex(line, r"^\[rest\] GET    200 /v1/catalogs/unity/namespaces/ns/tables/t  "
                         r"vended credentials, expire \d\d:\d\d:\d\d$")
        self.assertNoSecrets()

    def test_a_failed_commit_shows_what_it_required_and_why_it_failed(self):
        commit = {
            "identifier": {"namespace": ["ns"], "name": "t"},
            "requirements": [
                {"type": "assert-table-uuid", "uuid": "00000000-0000-0000-0000-000000000001"},
                {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 1},
            ],
            "updates": [
                {"action": "add-snapshot", "snapshot": {"snapshot-id": 2}},
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 2, "type": "branch"},
            ],
        }
        headers = {"Content-Type": "application/json"}
        resp, data = self.send(self.rest, "POST", REST_TABLE, body=json.dumps(commit), headers=headers)
        self.assertEqual(resp.status, 409)
        self.assertEqual(json.loads(data), COMMIT_FAILED)
        [entry] = self.entries()
        self.assertEqual(entry["request"], commit)
        self.assertEqual(entry["response"], COMMIT_FAILED)
        self.assertEqual(self.lines(), [
            "[rest] POST   409 /v1/catalogs/unity/namespaces/ns/tables/t  "
            "requires assert-table-uuid, assert-ref-snapshot-id; updates add-snapshot, set-snapshot-ref; "
            "CommitFailedException: Requirement failed: branch main has changed"
        ])

    def test_oauth_form_and_token_response_are_redacted(self):
        form = urllib.parse.urlencode({
            "grant_type": "client_credentials",
            "client_id": "dummy-client",
            "client_secret": DUMMY_CLIENT_SECRET,
            "scope": "PRINCIPAL_ROLE:ALL",
        })
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
        resp, data = self.send(self.rest, "POST", REST_TOKENS, body=form, headers=headers)
        self.assertEqual(json.loads(data), TOKEN_RESPONSE)
        self.assertEqual(FakeUpstream.seen[-1]["body"], form.encode())
        [entry] = self.entries()
        self.assertEqual(entry["request"], {
            "grant_type": "client_credentials",
            "client_id": "dummy-client",
            "client_secret": REDACTED,
            "scope": "PRINCIPAL_ROLE:ALL",
        })
        self.assertEqual(entry["response"], dict(TOKEN_RESPONSE, access_token=REDACTED))
        self.assertNoSecrets()

    def test_a_gzipped_response_passes_through_and_is_logged_decoded(self):
        resp, data = self.send(self.rest, "GET", REST_GZIP)
        self.assertEqual(resp.getheader("Content-Encoding"), "gzip")
        self.assertEqual(data, GZIPPED_CONFIG)
        [entry] = self.entries()
        self.assertEqual(entry["response"], {"defaults": {}, "overrides": {"token": REDACTED}})
        self.assertNoSecrets()

    def test_an_unreachable_upstream_is_a_502_in_the_iceberg_error_shape(self):
        dead = self.proxy("rest", wire_log.Upstream("127.0.0.1", free_port(), REST_PREFIX))
        resp, data = self.send(dead, "GET", REST_TABLE)
        self.assertEqual(resp.status, 502)
        error = json.loads(data)["error"]
        self.assertEqual((error["type"], error["code"]), ("WireLogUpstreamError", 502))
        [entry] = self.entries()
        self.assertIn("could not reach 127.0.0.1", entry["proxy_error"])
        self.assertIn("could not reach 127.0.0.1", self.lines()[-1])

    # ---- S3 ----------------------------------------------------------------------------

    def test_s3_chunked_put_arrives_intact_and_only_its_size_is_logged(self):
        headers = {
            "Content-Type": "application/octet-stream",
            "x-amz-content-sha256": "UNSIGNED-PAYLOAD",
            "x-amz-security-token": DUMMY_SESSION,
            "Authorization": f"AWS4-HMAC-SHA256 Credential={DUMMY_KEY_ID}/20261211/us-east-1/s3/aws4_request, "
                             f"SignedHeaders=host;x-amz-content-sha256, Signature={DUMMY_SIGNATURE}",
        }
        halves = iter([OBJECT_BYTES[:1000], OBJECT_BYTES[1000:]])
        resp, _ = self.send(self.s3, "PUT", OBJECT, body=halves, headers=headers, encode_chunked=True)
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.getheader("ETag"), '"dummy-etag"')
        seen = FakeUpstream.seen[-1]
        self.assertEqual(seen["body"], OBJECT_BYTES)
        self.assertEqual(seen["headers"]["Transfer-Encoding"], "chunked")
        self.assertEqual(seen["headers"]["Host"], f"127.0.0.1:{self.s3}")  # what SigV4 signed
        self.assertEqual(seen["headers"]["x-amz-security-token"], DUMMY_SESSION)
        [entry] = self.entries()
        self.assertEqual(entry["request_bytes"], len(OBJECT_BYTES))
        self.assertNotIn("request", entry)
        self.assertEqual(self.lines(), [f"[s3]   PUT    200 {OBJECT}  {len(OBJECT_BYTES):,} B up"])
        self.assertNoSecrets()

    def test_s3_head_range_and_delete_keep_their_framing(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.s3, timeout=10)
        self.addCleanup(conn.close)
        resp, data = self.send(self.s3, "HEAD", OBJECT, conn=conn)
        self.assertEqual((resp.status, resp.getheader("Content-Length"), data), (200, str(len(OBJECT_BYTES)), b""))
        resp, data = self.send(self.s3, "GET", OBJECT, headers={"Range": "bytes=0-3"}, conn=conn)
        self.assertEqual((resp.status, data), (206, OBJECT_BYTES[:4]))
        resp, data = self.send(self.s3, "DELETE", OBJECT, conn=conn)
        self.assertEqual((resp.status, data), (204, b""))
        # Still in step on the same keep-alive connection.
        resp, data = self.send(self.s3, "GET", OBJECT, conn=conn)
        self.assertEqual((resp.status, data), (200, OBJECT_BYTES))
        self.assertEqual(self.lines(), [
            f"[s3]   HEAD   200 {OBJECT}",
            f"[s3]   GET    206 {OBJECT}  bytes=0-3, 4 B down",
            f"[s3]   DELETE 204 {OBJECT}",
            f"[s3]   GET    200 {OBJECT}  {len(OBJECT_BYTES):,} B down",
        ])
        self.assertEqual(self.entries()[1]["range"], "bytes=0-3")

    def test_s3_errors_keep_only_their_code_and_message(self):
        resp, data = self.send(self.s3, "GET", FORBIDDEN)
        self.assertEqual((resp.status, data), (403, ACCESS_DENIED))
        [entry] = self.entries()
        self.assertEqual(entry["error"], {"code": "AccessDenied", "message": "Access Denied"})
        self.assertEqual(self.lines(), [f"[s3]   GET    403 {FORBIDDEN}  AccessDenied: Access Denied"])
        self.assertNoSecrets()

    def test_presigned_credentials_are_redacted_in_the_log_only(self):
        query = (
            f"X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={DUMMY_KEY_ID}%2F20261211%2Fus-east-1%2Fs3"
            f"%2Faws4_request&X-Amz-Security-Token={DUMMY_SESSION}&X-Amz-Signature={DUMMY_SIGNATURE}&partNumber=1"
        )
        self.send(self.s3, "GET", f"{OBJECT}?{query}")
        self.assertEqual(FakeUpstream.seen[-1]["path"], f"{OBJECT}?{query}")
        [entry] = self.entries()
        self.assertEqual(entry["path"], (
            f"{OBJECT}?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={REDACTED}"
            f"&X-Amz-Security-Token={REDACTED}&X-Amz-Signature={REDACTED}&partNumber=1"
        ))
        self.assertNoSecrets()


class RedactTest(unittest.TestCase):
    def test_secret_names(self):
        for key in ("s3.access-key-id", "s3.secret-access-key", "s3.session-token", "token", "access_token",
                    "refresh_token", "client_secret", "credential", "adls.sas-token.account", "gcs.oauth2.token",
                    "password", "Authorization"):
            self.assertTrue(wire_log.is_secret(key), key)
        for key in ("s3.session-token-expires-at-ms", "gcs.oauth2.token-expires-at", "token_type",
                    "issued_token_type", "client.refresh-credentials-endpoint", "client.region", "warehouse",
                    "s3.endpoint", "expires_in"):
            self.assertFalse(wire_log.is_secret(key), key)

    def test_strings_under_a_secret_key_are_hidden_even_in_lists(self):
        value = {"tokens": ["a", {"note": "kept", "token": "b"}], "token": "", "secret-count": 2}
        self.assertEqual(wire_log.redact(value), {
            "tokens": [REDACTED, {"note": "kept", "token": REDACTED}],
            "token": "",  # empty: nothing to hide
            "secret-count": 2,  # not a string
        })

    def test_bodies_that_are_not_json_or_forms_are_never_logged_raw(self):
        self.assertEqual(wire_log.loggable_body(b"{not json", "application/json"), "<9 bytes, application/json>")
        self.assertEqual(wire_log.loggable_body(b"\x00\x01", "application/octet-stream"),
                         "<2 bytes, application/octet-stream>")
        self.assertEqual(wire_log.loggable_body(b'{"token": "x"}', ""), {"token": REDACTED})
        self.assertIsNone(wire_log.loggable_body(b"", "application/json"))

    def test_query_without_credentials_is_untouched(self):
        for path in ("/v1/config?warehouse=unity", "/bucket/key", "/bucket?list-type=2&prefix=t%2F"):
            self.assertEqual(wire_log.redact_query(path), path)

    def test_s3_error_text_is_unescaped(self):
        body = b"<Error><Code>NoSuchKey</Code><Message>The key &apos;x&apos; does not exist</Message></Error>"
        self.assertEqual(wire_log.s3_error(body), {"code": "NoSuchKey", "message": "The key 'x' does not exist"})
        self.assertIsNone(wire_log.s3_error(b"<html>not s3</html>"))


class MainTest(unittest.TestCase):
    """The script as `just wire-log` runs it."""

    CHILD = (
        "import http.client, json, os, sys, urllib.parse\n"
        "u = urllib.parse.urlsplit(os.environ['UC_URL'])\n"
        "conn = http.client.HTTPConnection(u.hostname, u.port, timeout=10)\n"
        "conn.request('GET', '/api/2.1/unity-catalog/iceberg/v1/config')\n"
        "status = conn.getresponse().status\n"
        "keys = ('UC_URL', 'ICEBERG_REST_URI', 'S3_ENDPOINT_URL')\n"
        "print(json.dumps({'env': {k: os.environ[k] for k in keys}, 'status': status}))\n"
        "sys.exit(3)\n"
    )

    def run_script(self, *args):
        return subprocess.run([sys.executable, "-I", SCRIPT, *args], capture_output=True, text=True, timeout=30)

    def scratch(self) -> str:
        path = tempfile.mkdtemp(prefix="pg-wire-log-")
        self.addCleanup(shutil.rmtree, path, True)
        return path

    def test_a_command_runs_against_the_proxies_and_its_status_comes_back(self):
        log = os.path.join(self.scratch(), "wire", "requests.jsonl")
        dead = free_port()  # nothing listens here, so the child's request gets a 502
        result = self.run_script(
            "--rest-port", "0", "--s3-port", "0", "--log", log,
            "--rest-uri", f"http://127.0.0.1:{dead}/api/2.1/unity-catalog/iceberg",
            "--s3-endpoint", f"http://127.0.0.1:{dead}",
            "--", sys.executable, "-I", "-c", self.CHILD,
        )
        self.assertEqual(result.returncode, 3, result.stderr)
        child = json.loads(result.stdout)
        env = child["env"]
        self.assertRegex(env["UC_URL"], r"^http://localhost:[1-9]\d*$")
        self.assertEqual(env["ICEBERG_REST_URI"], env["UC_URL"] + "/api/2.1/unity-catalog/iceberg")
        self.assertRegex(env["S3_ENDPOINT_URL"], r"^http://localhost:[1-9]\d*$")
        self.assertEqual(child["status"], 502)
        with open(log) as f:
            [entry] = [json.loads(line) for line in f]
        self.assertEqual((entry["side"], entry["path"], entry["status"]), ("rest", REST_GZIP, 502))
        self.assertIn("[rest] GET    502 /v1/config  wire-log could not reach", result.stderr)

    def test_usage_errors(self):
        self.assertEqual(self.run_script("--rest-uri", "https://uc.example.com").returncode, 2)
        self.assertEqual(self.run_script("--s3-endpoint", "localhost:9100").returncode, 2)
        self.assertEqual(self.run_script("--").returncode, 2)
        with socket.socket() as busy:
            busy.bind(("127.0.0.1", 0))
            busy.listen()
            log = os.path.join(self.scratch(), "requests.jsonl")
            result = self.run_script("--rest-port", str(busy.getsockname()[1]), "--log", log, "--", "true")
        self.assertEqual(result.returncode, 1)
        self.assertIn("cannot listen on 127.0.0.1", result.stderr)


if __name__ == "__main__":
    unittest.main()
