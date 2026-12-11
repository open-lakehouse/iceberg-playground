#!/usr/bin/env python3
"""Log every Iceberg REST and S3 request a client makes, through two local proxies.

    python3 -I scripts/wire-log.py [OPTIONS]                  serve until Ctrl-C
    python3 -I scripts/wire-log.py [OPTIONS] -- COMMAND ...   run COMMAND through them

`just wire-log` runs it for the local stack, and `just wire-log rust::lesson 03`
runs one recipe through it. One proxy fronts the Iceberg REST catalog (Unity
Catalog), the other the S3 endpoint (RustFS). COMMAND runs with UC_URL,
ICEBERG_REST_URI, and S3_ENDPOINT_URL pointing at the proxies, which stop when
it exits; its exit status becomes this script's.

Each request prints one line to stderr and appends one JSON object to the log
(--log). The line is printed before the client gets its response, so it lands
in order with the client's own output:

    [rest] POST   200 /v1/catalogs/unity/namespaces/iceberg_rust/tables/rides  requires assert-table-uuid, ...
    [s3]   GET    206 /uc-warehouse/__unitystorage/tables/.../data/....parquet  bytes=0-2755, 2,756 B down

What the log keeps, and what it never keeps:

- Iceberg REST: method, path, status, duration, the User-Agent and
  X-Iceberg-Access-Delegation headers, and JSON or form bodies with every
  credential replaced by "<redacted>": the vended S3 session
  (s3.access-key-id, s3.secret-access-key, s3.session-token), OAuth tokens and
  client secrets, and any other key named like a secret. Authorization
  headers are forwarded, never logged.
- S3: method, path, status, duration, Range, byte counts, and an error
  response's code and message. Never bodies or other headers, so neither table
  data nor signatures; credentials in a presigned URL's query string are
  redacted.

The traffic itself passes through unchanged. In particular, the Host header is
forwarded as the client sent it, so SigV4 signatures, which cover the host,
still verify. Plain HTTP on 127.0.0.1 only: this is for the local stack.
Standard library only; run with `python3 -I`.
"""

from __future__ import annotations

import argparse
import datetime
import gzip
import html
import http.client
import http.server
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.parse
from typing import NamedTuple

DEFAULT_REST_URI = "http://localhost:8181/api/2.1/unity-catalog/iceberg"
DEFAULT_S3_ENDPOINT = "http://localhost:9100"
DEFAULT_LOG = os.path.join("wire-log", "requests.jsonl")
REDACTED = "<redacted>"
UPSTREAM_TIMEOUT_S = 300
NOTE_LIMIT = 300

# JSON and form keys whose values are credentials: the vended S3 session
# (s3.access-key-id, s3.secret-access-key, s3.session-token), OAuth (token,
# access_token, client_secret, credential, assertion), and anything else
# named like one...
SECRET_KEY = re.compile(
    r"token|secret|password|credential|authorization|assertion|access-key|private-key|api-key|signature", re.I
)
# ...except the plain values named after them: s3.session-token-expires-at-ms,
# token_type, client.refresh-credentials-endpoint.
NOT_SECRET_KEY = re.compile(r"(expires-at|expires-at-ms|expires-in|expires_in|token[-_]type|endpoint|uri|url)$", re.I)
# Query parameters that carry credentials: presigned S3 URLs (SigV4 and SigV2), and OAuth.
SECRET_PARAMS = {
    "x-amz-credential", "x-amz-signature", "x-amz-security-token", "awsaccesskeyid", "signature",
    "access_token", "token",
}
# Hop-by-hop headers belong to one connection, not to the request (RFC 9110,
# section 7.6.1). Expect is dropped too: the proxy has already answered it.
HOP_BY_HOP = {
    "connection", "keep-alive", "proxy-connection", "proxy-authorization", "te", "trailer",
    "transfer-encoding", "upgrade", "expect",
}
# The only REST request headers the log keeps. Authorization is never among them.
REST_HEADERS = ("user-agent", "x-iceberg-access-delegation")
# S3 error responses: only these two elements are kept. SignatureDoesNotMatch
# errors from AWS also echo the canonical request, which can hold the session token.
S3_ERROR_CODE = re.compile(rb"<Code>([^<]{1,100})</Code>")
S3_ERROR_MESSAGE = re.compile(rb"<Message>([^<]{0,500})</Message>")


class Upstream(NamedTuple):
    """Where a proxy forwards to, and the path prefix its client was configured with."""

    host: str
    port: int
    path: str


def upstream(url: str, flag: str) -> Upstream:
    parts = urllib.parse.urlsplit(url.strip())
    try:
        port = parts.port or 80
    except ValueError:
        port = None
    if parts.scheme != "http" or not parts.hostname or port is None:
        raise ValueError(f"{flag} must be a plain http:// URL (the proxy does not speak TLS), got {url!r}")
    return Upstream(parts.hostname, port, parts.path.rstrip("/"))


# ---- Redaction -------------------------------------------------------------------


def is_secret(key: str) -> bool:
    return bool(SECRET_KEY.search(key)) and not NOT_SECRET_KEY.search(key)


def redact(value, secret: bool = False):
    """Parsed JSON with its credentials replaced.

    A key named like a secret hides the strings directly under it, in lists
    too. A nested object's own keys decide for its values, so
    `storage-credentials[].prefix` stays readable while the credentials next
    to it do not.
    """
    if isinstance(value, dict):
        return {k: redact(v, is_secret(str(k))) for k, v in value.items()}
    if isinstance(value, list):
        return [redact(v, secret) for v in value]
    if secret and isinstance(value, str) and value:
        return REDACTED
    return value


def loggable_body(body: bytes, content_type: str, content_encoding: str = ""):
    """A REST body as the log keeps it: redacted JSON or form fields, else only its size."""
    if not body:
        return None
    if content_encoding.strip().lower() in ("gzip", "x-gzip"):
        try:
            body = gzip.decompress(body)
        except (OSError, EOFError):
            return f"<{len(body):,} bytes, gzip>"
    media = content_type.split(";", 1)[0].strip().lower()
    if "json" in media or (not media and body.lstrip()[:1] in (b"{", b"[")):
        try:
            return redact(json.loads(body))
        except ValueError:
            pass
    elif media == "application/x-www-form-urlencoded":
        pairs = urllib.parse.parse_qsl(body.decode("utf-8", "replace"), keep_blank_values=True)
        return {k: REDACTED if v and is_secret(k) else v for k, v in pairs}
    return f"<{len(body):,} bytes{', ' + media if media else ''}>"


def redact_query(path: str) -> str:
    """`path` with credential query parameters (presigned URLs, tokens) redacted."""
    base, sep, query = path.partition("?")
    if not sep:
        return path
    items = []
    for item in query.split("&"):
        name, eq, _ = item.partition("=")
        if eq and urllib.parse.unquote_plus(name).lower() in SECRET_PARAMS:
            item = f"{name}={REDACTED}"
        items.append(item)
    return f"{base}?{'&'.join(items)}"


def s3_error(body: bytes) -> dict | None:
    """An S3 error response's code and message, and nothing else from it."""
    code = S3_ERROR_CODE.search(body)
    if not code:
        return None
    message = S3_ERROR_MESSAGE.search(body)
    text = lambda m: html.unescape(m.group(1).decode("utf-8", "replace")) if m else ""  # noqa: E731
    return {"code": text(code), "message": text(message)}


# ---- One line per request ----------------------------------------------------------


def clip(text: str) -> str:
    text = " ".join(text.split())
    return text if len(text) <= NOTE_LIMIT else text[: NOTE_LIMIT - 1] + "…"


def vended(response) -> str | None:
    """The note for a REST response that hands out storage credentials, else None."""
    if not isinstance(response, dict):
        return None
    configs = [response.get("config")]
    configs += [c.get("config") for c in response.get("storage-credentials") or [] if isinstance(c, dict)]
    configs = [c for c in configs if isinstance(c, dict)]
    if not any(is_secret(k) for c in configs for k in c):
        return None
    for c in configs:
        expires = c.get("s3.session-token-expires-at-ms")
        if isinstance(expires, (str, int)) and str(expires).isdigit():
            return f"vended credentials, expire {time.strftime('%H:%M:%S', time.localtime(int(expires) / 1000))}"
    return "vended credentials"


def rest_note(request, response) -> str:
    """What a REST call did, when there is a short way to say it."""
    notes = []
    if isinstance(request, dict) and ("requirements" in request or "updates" in request):
        reqs = [r.get("type", "?") for r in request.get("requirements") or [] if isinstance(r, dict)]
        ups = [u.get("action", "?") for u in request.get("updates") or [] if isinstance(u, dict)]
        notes.append(f"requires {', '.join(reqs) or 'nothing'}; updates {', '.join(ups) or 'nothing'}")
    credentials = vended(response)
    if credentials:
        notes.append(credentials)
    if isinstance(response, dict) and isinstance(response.get("error"), dict):
        error = response["error"]
        notes.append(f"{error.get('type') or 'error'}: {error.get('message') or ''}".rstrip(": "))
    return clip("; ".join(notes))


def s3_note(range_header: str | None, sent: int, received: int, error: dict | None) -> str:
    notes = []
    if error:
        notes.append(f"{error['code']}: {error['message']}".rstrip(": "))
    if range_header:
        notes.append(range_header)
    if sent:
        notes.append(f"{sent:,} B up")
    if received and not error:
        notes.append(f"{received:,} B down")
    return clip(", ".join(notes))


class Wire:
    """Where every request ends up: one JSON line in the log, one line on `out`."""

    def __init__(self, log, out):
        self._log, self._out = log, out
        self._lock = threading.Lock()
        self._seq = 0

    def record(self, entry: dict, line: str) -> None:
        with self._lock:
            self._seq += 1
            try:
                self._log.write(json.dumps({"seq": self._seq, **entry}) + "\n")
                self._log.flush()
            except ValueError:
                return  # the log closed under a request still in flight at shutdown
            print(line, file=self._out, flush=True)


def say(text: str) -> None:
    print(f"wire-log: {text}", file=sys.stderr, flush=True)


# ---- The proxies -------------------------------------------------------------------


class ProxyServer(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_port = False  # a port already in use is an error, never a shared listener

    def handle_error(self, request, client_address):
        if isinstance(sys.exc_info()[1], (ConnectionError, TimeoutError)):
            return  # the client went away; nothing to report
        super().handle_error(request, client_address)


def proxy_handler(side: str, target: Upstream, wire: Wire):
    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"  # keep-alive, as the clients expect

        def log_message(self, *args):  # Wire records every request instead
            pass

        def read_body(self) -> tuple[bytes, bool]:
            """The request body, and whether it arrived chunked."""
            if "chunked" not in self.headers.get("Transfer-Encoding", "").lower():
                length = int(self.headers.get("Content-Length") or 0)
                return (self.rfile.read(length) if length > 0 else b""), False
            chunks = []
            while True:
                size = int(self.rfile.readline(65537).split(b";", 1)[0].strip(), 16)
                if size == 0:
                    while self.rfile.readline(65537) not in (b"\r\n", b"\n", b""):
                        pass  # trailer fields
                    return b"".join(chunks), True
                chunks.append(self.rfile.read(size))
                self.rfile.readline(65537)  # the CRLF after each chunk

        def forward(self):
            started, when = time.monotonic(), datetime.datetime.now(datetime.timezone.utc)
            try:
                body, chunked = self.read_body()
            except ValueError:
                self.send_error(400, "Malformed chunked request body")
                return
            dropped = HOP_BY_HOP | {h.strip().lower() for h in self.headers.get("Connection", "").split(",")}
            if chunked:
                dropped.add("content-length")
            problem = None
            conn = http.client.HTTPConnection(target.host, target.port, timeout=UPSTREAM_TIMEOUT_S)
            try:
                # Header by header, Host included, exactly as the client sent them:
                # http.client would otherwise add its own Host and Accept-Encoding.
                conn.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
                for name, value in self.headers.items():
                    if name.lower() not in dropped:
                        conn.putheader(name, value)
                if chunked:
                    conn.putheader("Transfer-Encoding", "chunked")
                conn.endheaders()
                if chunked:
                    conn.send((f"{len(body):X}\r\n".encode() + body + b"\r\n" if body else b"") + b"0\r\n\r\n")
                elif body:
                    conn.send(body)
                resp = conn.getresponse()
                status, reason, headers, data = resp.status, resp.reason, resp.getheaders(), resp.read()
            except (OSError, http.client.HTTPException) as e:
                problem = f"wire-log could not reach {target.host}:{target.port}: {str(e) or type(e).__name__}"
                status, reason, headers = 502, "Bad Gateway", [("Content-Type", "application/json")]
                error = {"message": problem, "type": "WireLogUpstreamError", "code": 502}
                data = json.dumps({"error": error}).encode()
            finally:
                conn.close()

            # Record first, then reply: the client cannot print anything about
            # this response before its line is out.
            wire.record(*self.describe(when, started, status, body, headers, data, problem))
            self.reply(status, reason, headers, data)

        def describe(self, when, started, status, body, headers, data, problem) -> tuple[dict, str]:
            path = redact_query(self.path)
            entry = {
                "time": when.isoformat(timespec="milliseconds"),
                "side": side,
                "method": self.command,
                "path": path,
                "status": status,
                "ms": round((time.monotonic() - started) * 1000, 1),
            }
            if side == "rest":
                kept = {h: self.headers[h] for h in REST_HEADERS if self.headers.get(h) is not None}
                if kept:
                    entry["headers"] = kept
                response_header = lambda n: next((v for k, v in headers if k.lower() == n), "")  # noqa: E731
                entry["request"] = loggable_body(
                    body, self.headers.get("Content-Type", ""), self.headers.get("Content-Encoding", "")
                )
                entry["response"] = loggable_body(
                    data, response_header("content-type"), response_header("content-encoding")
                )
                note = rest_note(entry["request"], entry["response"])
                prefix = target.path
                if prefix and path.startswith(prefix) and path[len(prefix) : len(prefix) + 1] in ("/", "?", ""):
                    path = path[len(prefix) :] or "/"
            else:
                range_header = self.headers.get("Range")
                if range_header:
                    entry["range"] = range_header
                entry["request_bytes"], entry["response_bytes"] = len(body), len(data)
                error = s3_error(data) if status >= 400 and not problem else None
                if error:
                    entry["error"] = error
                note = s3_note(range_header, len(body), len(data), error)
            if problem:
                entry["proxy_error"] = problem
                note = clip(problem)
            line = f"{'[' + side + ']':<6} {self.command:<6} {status} {path}" + (f"  {note}" if note else "")
            return entry, line

        def reply(self, status, reason, headers, data):
            bodiless = self.command == "HEAD" or status in (204, 304) or status < 200
            self.send_response_only(status, reason)
            for name, value in headers:
                lower = name.lower()
                # A HEAD reply keeps the upstream Content-Length: the size of what a GET would return.
                if lower in HOP_BY_HOP or (lower == "content-length" and not bodiless):
                    continue
                self.send_header(name, value)
            if not bodiless:
                self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if not bodiless:
                self.wfile.write(data)

        do_GET = do_HEAD = do_POST = do_PUT = do_PATCH = do_DELETE = do_OPTIONS = forward  # noqa: N815

    return Handler


def start_proxy(side: str, port: int, target: Upstream, wire: Wire) -> ProxyServer:
    """Listen on 127.0.0.1:`port` (0 picks a free one) and forward to `target`."""
    server = ProxyServer(("127.0.0.1", port), proxy_handler(side, target, wire))
    # A short poll interval: shutdown() waits for it, and runs as soon as COMMAND exits.
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
    return server


# ---- Running ----------------------------------------------------------------------


def exit_status(returncode: int) -> int:
    return returncode if returncode >= 0 else 128 - returncode


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    command = []
    if "--" in argv:
        split = argv.index("--")
        argv, command = argv[:split], argv[split + 1 :]
        if not command:
            say("nothing to run after --")
            return 2
    parser = argparse.ArgumentParser(
        description=__doc__.split("\n\n")[0], usage="%(prog)s [OPTIONS] [-- COMMAND ...]"
    )
    add = parser.add_argument
    add("--rest-uri", default=DEFAULT_REST_URI, help=f"Iceberg REST URI clients use (default: {DEFAULT_REST_URI})")
    add("--s3-endpoint", default=DEFAULT_S3_ENDPOINT, help=f"S3 endpoint clients use (default: {DEFAULT_S3_ENDPOINT})")
    add("--rest-port", type=int, default=18181, help="port for the REST proxy (default: 18181; 0 picks one)")
    add("--s3-port", type=int, default=19100, help="port for the S3 proxy (default: 19100; 0 picks one)")
    add("--log", default=DEFAULT_LOG, help=f"JSON-lines file to append to (default: {DEFAULT_LOG})")
    args = parser.parse_args(argv)
    try:
        rest_target = upstream(args.rest_uri, "--rest-uri")
        s3_target = upstream(args.s3_endpoint, "--s3-endpoint")
    except ValueError as e:
        print(f"wire-log: {e}", file=sys.stderr)
        return 2

    if os.path.dirname(args.log):
        os.makedirs(os.path.dirname(args.log), exist_ok=True)
    with open(args.log, "a", encoding="utf-8") as log:
        wire = Wire(log, sys.stderr)
        servers = []
        try:
            for side, port, target in (("rest", args.rest_port, rest_target), ("s3", args.s3_port, s3_target)):
                try:
                    servers.append(start_proxy(side, port, target, wire))
                except (OSError, OverflowError) as e:  # in use, or not a port number
                    reason = getattr(e, "strerror", None) or str(e)
                    say(f"cannot listen on 127.0.0.1:{port} ({reason}); pick another --{side}-port")
                    return 1
            rest_port, s3_port = (s.server_address[1] for s in servers)
            env = {
                "UC_URL": f"http://localhost:{rest_port}",
                "ICEBERG_REST_URI": f"http://localhost:{rest_port}{rest_target.path}",
                "S3_ENDPOINT_URL": f"http://localhost:{s3_port}{s3_target.path}",
            }
            say(f"Iceberg REST  http://localhost:{rest_port} -> {rest_target.host}:{rest_target.port}")
            say(f"S3            http://localhost:{s3_port} -> {s3_target.host}:{s3_target.port}")
            say(f"appending to {args.log}")
            if not command:
                say("serving until Ctrl-C. Point a client at the proxies with:")
                print("  export " + " ".join(f"{k}={v}" for k, v in env.items()), file=sys.stderr, flush=True)
                try:
                    while True:
                        time.sleep(3600)
                except KeyboardInterrupt:
                    return 0
            shown = " ".join([os.path.basename(command[0]), *command[1:]])
            say(f"running `{shown}` with {', '.join(env)} pointing at the proxies")
            try:
                child = subprocess.Popen(command, env={**os.environ, **env})
            except OSError as e:
                say(f"cannot run {command[0]}: {e.strerror}")
                return 127
            while True:
                try:
                    return exit_status(child.wait())
                except KeyboardInterrupt:
                    pass  # the child got the same Ctrl-C; it decides when to stop
        finally:
            for server in servers:
                server.shutdown()
                server.server_close()


if __name__ == "__main__":
    sys.exit(main())
