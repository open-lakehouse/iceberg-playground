#!/usr/bin/env python3
"""Sign in to Unity Catalog through Google (or another OIDC provider) and keep
the resulting UC access token in the macOS Keychain. Run it through just:

    just login          browser sign-in; stores the UC token for UC_URL
    just whoami         who the stored token is for, and when it expires
    just logout         delete the stored token
    just login-secret   store the OAuth client secret (prompted, not echoed)

Tokens and secrets are never printed. `token` writes the stored token to
stdout for other programs (the Justfile) and refuses when stdout is a terminal.

The flow, from the native-app OAuth guidance (RFC 8252):

1. Authorization code with PKCE (RFC 7636, S256), a random `state` and `nonce`,
   redirected to a one-shot listener bound to 127.0.0.1 only.
2. The code goes to the provider's token endpoint for an OIDC `id_token`, whose
   audience, issuer, nonce, and expiry are checked here; UC checks the
   signature.
3. The `id_token` is exchanged at UC (RFC 8693 token exchange, the same request
   as `bin/uc auth login`) for a UC access token: the only kind UC accepts on
   API calls. Only that token is kept.

Standard library only; run with `python3 -I`.
"""

from __future__ import annotations

import argparse
import base64
import getpass
import hashlib
import hmac
import html
import http.server
import json
import os
import re
import secrets
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import webbrowser

TOKEN_SERVICE = "iceberg-playground.uc-token"
SECRET_SERVICE = "iceberg-playground.oauth-client-secret"
EXCHANGE_PATH = "/api/1.0/unity-control/auth/tokens"
GOOGLE_AUTHORIZE = "https://accounts.google.com/o/oauth2/v2/auth"
GOOGLE_TOKEN = "https://oauth2.googleapis.com/token"
GOOGLE_ISSUER = "https://accounts.google.com"
# JWTs and OAuth client secrets: base64url plus dots. Anything else is refused
# rather than passed to `security -i`, which parses its input as commands.
SAFE_VALUE = re.compile(r"[A-Za-z0-9._\-]+")
# Keychain account names: a normalized UC URL, or an OAuth client id.
SAFE_ACCOUNT = re.compile(r"[A-Za-z0-9._\-:/]+")
CALLBACK_TIMEOUT_S = 300


class LoginError(Exception):
    """A failure to report to the user, without a traceback."""


# ---- Keychain ------------------------------------------------------------------


def keychain_get(service: str, account: str) -> str | None:
    r = subprocess.run(
        ["security", "find-generic-password", "-s", service, "-a", account, "-w"],
        capture_output=True,
        text=True,
    )
    return r.stdout.rstrip("\n") if r.returncode == 0 else None


def keychain_set(service: str, account: str, value: str) -> None:
    """Store `value` without it ever appearing in a process argument list.

    `security add-generic-password -w` reads a prompted value from stdin, but
    silently truncates it to 128 characters, which corrupts JWTs. `security -i`
    reads whole commands from stdin instead, so the value stays off argv; it is
    restricted to SAFE_VALUE characters and verified by reading it back.
    """
    if not SAFE_VALUE.fullmatch(value):
        raise LoginError("refusing to store a value with characters outside [A-Za-z0-9._-]")
    if not SAFE_VALUE.fullmatch(service) or not SAFE_ACCOUNT.fullmatch(account):
        raise LoginError(f"refusing an unexpected Keychain name {service!r} / {account!r}")
    command = f'add-generic-password -U -s "{service}" -a "{account}" -w {value}\n'
    r = subprocess.run(["security", "-i"], input=command, capture_output=True, text=True)
    if r.returncode != 0 or keychain_get(service, account) != value:
        raise LoginError(f"could not store the Keychain item {service!r} for {account}")


def keychain_delete(service: str, account: str) -> bool:
    r = subprocess.run(
        ["security", "delete-generic-password", "-s", service, "-a", account],
        capture_output=True,
    )
    return r.returncode == 0


# ---- Tokens ---------------------------------------------------------------------


def jwt_claims(token: str) -> dict:
    """The payload of a JWT, unverified (signatures are checked by UC)."""
    try:
        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        return json.loads(base64.urlsafe_b64decode(payload))
    except (IndexError, ValueError) as e:
        raise LoginError(f"not a JWT: {e}") from None


def fingerprint(token: str) -> str:
    """A short, non-reversible label for a token, safe to show."""
    return "sha256:" + hashlib.sha256(token.encode()).hexdigest()[:12]


def describe(token: str) -> str:
    claims = jwt_claims(token)
    who = claims.get("email") or claims.get("sub") or "?"
    exp = claims.get("exp")
    if exp is None:
        expiry = "no expiry"
    else:
        left = int(exp - time.time())
        when = time.strftime("%Y-%m-%d %H:%M %Z", time.localtime(exp))
        expiry = f"expires {when} ({left // 3600}h{left % 3600 // 60:02d}m left)" if left > 0 else f"EXPIRED at {when}"
    return f"{who}, issuer {claims.get('iss', '?')}, {expiry}, {fingerprint(token)}"


def normalize_url(url: str) -> str:
    parts = urllib.parse.urlsplit(url.strip())
    if parts.scheme not in ("http", "https") or not parts.netloc:
        raise LoginError(f"UC_URL must be an http(s) URL, got {url!r}")
    path = parts.path.rstrip("/")
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc.lower(), path, "", ""))


def post_form(url: str, form: dict, headers: dict | None = None) -> dict:
    req = urllib.request.Request(
        url,
        data=urllib.parse.urlencode(form).encode(),
        headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json", **(headers or {})},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as e:
        # Error bodies carry the provider's or UC's reason, never our tokens.
        body = e.read().decode(errors="replace")[:800]
        raise LoginError(f"{url} answered HTTP {e.code}: {body}") from None
    except urllib.error.URLError as e:
        raise LoginError(f"could not reach {url}: {e.reason}") from None


# ---- The browser leg ---------------------------------------------------------------


class Callback(http.server.BaseHTTPRequestHandler):
    """Receives the provider's redirect once, then the server shuts down.

    Any other local request (a stray or forged one) is refused with an error
    page and changes nothing: it must not set `result` or `done`, or anything
    that can reach 127.0.0.1 could cancel the login before the real redirect.
    """

    expected_state = ""
    result: dict = {}
    done = threading.Event()

    def do_GET(self):  # noqa: N802 (http.server API)
        query = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
        get = lambda k: (query.get(k) or [""])[0]  # noqa: E731
        if not (get("state") or get("error") or get("code")):
            self._reply(404, "Not the sign-in callback.")
            return
        if Callback.done.is_set():
            self._reply(409, "This sign-in was already handled. You can close this tab.")
            return
        if not hmac.compare_digest(get("state"), self.expected_state):
            # Not ours: refuse, but keep waiting for the real redirect.
            self._reply(400, "Ignored a response this login did not start. If you signed in, wait a moment.")
            return
        if get("error"):
            Callback.result = {"error": f"{get('error')}: {get('error_description')}"}
            self._reply(400, f"Sign-in failed: {get('error')}. You can close this tab.")
        else:
            Callback.result = {"code": get("code")}
            self._reply(200, "Signed in. You can close this tab and return to the terminal.")
        Callback.done.set()

    def _reply(self, status: int, message: str):
        body = f"<!doctype html><title>iceberg-playground</title><p>{html.escape(message)}</p>".encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):  # the request line contains the code
        pass


def browser_code(authorize_url: str, client_id: str, port: int, host: str) -> tuple[str, str, str, str]:
    """Run the browser leg. Returns (code, redirect_uri, code_verifier, nonce).

    Google matches redirect URIs exactly for "Web application" OAuth clients,
    port included, so those need a pinned port registered on the client. A
    random port (port 0) only works for "Desktop app" clients, which accept any
    loopback port.
    """
    try:
        server = http.server.HTTPServer(("127.0.0.1", port), Callback)
    except OSError as e:
        raise LoginError(
            f"cannot listen on 127.0.0.1:{port} ({e.strerror}); free the port, or pick another "
            "UC_OAUTH_REDIRECT_PORT and register http://localhost:<port> on the OAuth client"
        ) from None
    redirect_uri = f"http://{host}:{server.server_address[1]}"
    if port:
        print(f"Redirect URI: {redirect_uri}  (register exactly this on a Web application client)")
    else:
        print(
            f"Redirect URI: {redirect_uri}  (random port: fine for a Desktop app client; a Web\n"
            "application client answers redirect_uri_mismatch, so set UC_OAUTH_REDIRECT_PORT\n"
            "and register http://localhost:<that port> on it)"
        )
    verifier = secrets.token_urlsafe(64)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    state, nonce = secrets.token_urlsafe(24), secrets.token_urlsafe(24)
    Callback.expected_state, Callback.result = state, {}
    Callback.done.clear()

    url = authorize_url + "?" + urllib.parse.urlencode({
        "response_type": "code",
        "client_id": client_id,
        "redirect_uri": redirect_uri,
        "scope": "openid email profile",
        "state": state,
        "nonce": nonce,
        "code_challenge": challenge,
        "code_challenge_method": "S256",
        "prompt": "select_account",
    })
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"Opening the sign-in page in your browser (listening on {redirect_uri}).")
    print("If it does not open, visit this URL yourself (it holds no secrets):\n")
    print(f"  {url}\n", flush=True)
    webbrowser.open(url)
    try:
        if not Callback.done.wait(CALLBACK_TIMEOUT_S):
            raise LoginError(f"no sign-in response within {CALLBACK_TIMEOUT_S}s")
    finally:
        server.shutdown()
        server.server_close()
    if "error" in Callback.result:
        raise LoginError(Callback.result["error"])
    return Callback.result["code"], redirect_uri, verifier, nonce


def check_id_token(id_token: str, client_id: str, issuer: str, nonce: str) -> dict:
    """Defence in depth before handing the token to UC, which verifies the signature."""
    claims = jwt_claims(id_token)
    issuers = {issuer, issuer.removeprefix("https://")} if issuer == GOOGLE_ISSUER else {issuer}
    aud = claims.get("aud")
    if client_id not in (aud if isinstance(aud, list) else [aud]):
        raise LoginError(f"id_token audience {aud!r} is not UC_OAUTH_CLIENT_ID")
    if claims.get("iss") not in issuers:
        raise LoginError(f"id_token issuer {claims.get('iss')!r} is not {issuer!r} (UC_OAUTH_ISSUER)")
    if not hmac.compare_digest(str(claims.get("nonce", "")), nonce):
        raise LoginError("id_token nonce does not match this login")
    if claims.get("exp", 0) < time.time():
        raise LoginError("id_token has already expired")
    if claims.get("email_verified") is False:
        print("warning: the provider says this email address is not verified", file=sys.stderr)
    return claims


# ---- Commands ----------------------------------------------------------------------


def env(name: str, default: str = "") -> str:
    return os.environ.get(name, "").strip() or default


def just(recipe: str) -> str:
    """The command to suggest: `just on ecs login` when run via `just on ecs`."""
    target = env("PLAYGROUND_ENV_FILE").removeprefix(".env.").removeprefix(".env")
    return f"just on {target} {recipe}" if target else f"just {recipe}"


def client_secret(client_id: str) -> str | None:
    """`UC_SERVER_CLIENT_SECRET` (the name `bin/uc auth login` uses), else the Keychain."""
    return env("UC_SERVER_CLIENT_SECRET") or keychain_get(SECRET_SERVICE, client_id)


def cmd_login(uc_url: str) -> None:
    client_id = env("UC_OAUTH_CLIENT_ID")
    if not client_id:
        raise LoginError("set UC_OAUTH_CLIENT_ID (the OAuth client the UC server's server.client-id names)")
    port = int(env("UC_OAUTH_REDIRECT_PORT", "0"))
    host = env("UC_OAUTH_REDIRECT_HOST", "localhost")
    secret = client_secret(client_id)

    code, redirect_uri, verifier, nonce = browser_code(
        env("UC_OAUTH_AUTHORIZATION_URL", GOOGLE_AUTHORIZE), client_id, port, host
    )
    form = {
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": redirect_uri,
        "client_id": client_id,
        "code_verifier": verifier,
    }
    if secret:
        form["client_secret"] = secret
    try:
        tokens = post_form(env("UC_OAUTH_TOKEN_URL", GOOGLE_TOKEN), form)
    except LoginError as e:
        hint = "" if secret else f" (no client secret found: `{just('login-secret')}`, or set UC_SERVER_CLIENT_SECRET)"
        raise LoginError(f"{e}{hint}") from None
    id_token = tokens.get("id_token")
    if not id_token:
        raise LoginError("the provider returned no id_token (is `openid` an allowed scope?)")
    claims = check_id_token(id_token, client_id, env("UC_OAUTH_ISSUER", GOOGLE_ISSUER), nonce)
    print(f"Signed in to the provider as {claims.get('email') or claims.get('sub')}; exchanging for a UC token.")

    exchanged = post_form(uc_url + EXCHANGE_PATH, {
        "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
        "requested_token_type": "urn:ietf:params:oauth:token-type:access_token",
        "subject_token_type": "urn:ietf:params:oauth:token-type:id_token",
        "subject_token": id_token,
    })
    uc_token = exchanged.get("access_token")
    if not uc_token:
        raise LoginError("UC returned no access_token")
    keychain_set(TOKEN_SERVICE, uc_url, uc_token)
    print(f"UC token stored in the Keychain ({TOKEN_SERVICE!r}, account {uc_url}):")
    print(f"  {describe(uc_token)}")


def cmd_whoami(uc_url: str) -> None:
    token = keychain_get(TOKEN_SERVICE, uc_url)
    if not token:
        raise LoginError(f"no stored token for {uc_url}: `{just('login')}`")
    print(f"{uc_url}: {describe(token)}")


def cmd_token(uc_url: str) -> None:
    if sys.stdout.isatty():
        raise LoginError(f"refusing to print the token to a terminal; use `{just('whoami')}` to inspect it")
    token = keychain_get(TOKEN_SERVICE, uc_url)
    if not token:
        raise LoginError(f"no stored token for {uc_url}: `{just('login')}`")
    sys.stdout.write(token)


def cmd_logout(uc_url: str) -> None:
    gone = keychain_delete(TOKEN_SERVICE, uc_url)
    print(f"{'Deleted' if gone else 'No'} stored UC token for {uc_url}.")


def cmd_store_secret(_uc_url: str) -> None:
    client_id = env("UC_OAUTH_CLIENT_ID")
    if not client_id:
        raise LoginError("set UC_OAUTH_CLIENT_ID first")
    secret = getpass.getpass(f"OAuth client secret for {client_id} (not echoed): ").strip()
    if not secret:
        raise LoginError("no secret entered")
    keychain_set(SECRET_SERVICE, client_id, secret)
    print(f"Stored in the Keychain ({SECRET_SERVICE!r}, account {client_id}).")


COMMANDS = {
    "login": cmd_login,
    "whoami": cmd_whoami,
    "token": cmd_token,
    "logout": cmd_logout,
    "store-secret": cmd_store_secret,
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("command", choices=COMMANDS)
    parser.add_argument(
        "--uc-url",
        default=env("UC_URL") or f"http://localhost:{env('UC_PORT', '8181')}",
        help="Unity Catalog base URL, the Keychain account (default: UC_URL, else http://localhost:$UC_PORT)",
    )
    args = parser.parse_args()
    if sys.platform != "darwin":
        print("uc-login: the token store uses the macOS Keychain; set UC_TOKEN instead", file=sys.stderr)
        return 2
    try:
        COMMANDS[args.command](normalize_url(args.uc_url))
    except LoginError as e:
        print(f"uc-login: {e}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
