"""Loopback tests for the OAuth callback in uc-login.py. Standard library only.

    python3 -I -m unittest discover -s scripts/tests -p 'test_*.py'
    python3 -I scripts/tests/test_uc_login.py

Everything stays on 127.0.0.1 with dummy values: no browser, no provider, no
Keychain, no UC. `webbrowser.open` is replaced by a fake "browser" that sends
the callback requests itself.
"""

from __future__ import annotations

import contextlib
import http.client
import http.server
import importlib.util
import io
import os
import threading
import unittest
import urllib.parse
from unittest import mock

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), os.pardir, "uc-login.py")
spec = importlib.util.spec_from_file_location("uc_login", SCRIPT)
uc_login = importlib.util.module_from_spec(spec)
spec.loader.exec_module(uc_login)

STATE = "dummy-state-value"
AUTHORIZE = "https://idp.invalid/authorize"


def get(port: int, query: str) -> tuple[int, str]:
    """GET /?query on the loopback listener, bypassing any proxy settings."""
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request("GET", "/" + (f"?{query}" if query else ""))
        resp = conn.getresponse()
        return resp.status, resp.read().decode()
    finally:
        conn.close()


class CallbackHandlerTest(unittest.TestCase):
    """The handler alone, on a real socket, with a fixed expected state."""

    def setUp(self):
        cb = uc_login.Callback
        cb.expected_state, cb.result = STATE, {}
        cb.done.clear()
        self.server = http.server.HTTPServer(("127.0.0.1", 0), cb)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self._stop)

    def _stop(self):
        self.server.shutdown()
        self.server.server_close()

    def assertUntouched(self):
        """The login has neither a result nor a completion signal."""
        self.assertEqual(uc_login.Callback.result, {})
        self.assertFalse(uc_login.Callback.done.is_set())

    def test_mismatched_state_is_rejected_without_ending_the_login(self):
        self.assertEqual(get(self.port, "code=forged&state=wrong")[0], 400)
        self.assertUntouched()

    def test_missing_state_is_rejected_without_ending_the_login(self):
        self.assertEqual(get(self.port, "code=forged")[0], 400)
        self.assertUntouched()

    def test_error_without_valid_state_is_rejected_without_ending_the_login(self):
        for query in ("error=access_denied", "error=access_denied&state=wrong"):
            self.assertEqual(get(self.port, query)[0], 400, query)
            self.assertUntouched()

    def test_unrelated_request_is_a_404_and_ignored(self):
        self.assertEqual(get(self.port, "")[0], 404)
        self.assertUntouched()

    def test_valid_callback_completes_after_rejected_ones(self):
        for query in ("code=forged&state=wrong", "code=forged"):
            self.assertEqual(get(self.port, query)[0], 400)
        self.assertEqual(get(self.port, f"code=real-code&state={STATE}")[0], 200)
        self.assertEqual(uc_login.Callback.result, {"code": "real-code"})
        self.assertTrue(uc_login.Callback.done.is_set())

    def test_success_is_not_overwritten_by_later_requests(self):
        self.assertEqual(get(self.port, f"code=real-code&state={STATE}")[0], 200)
        for query in (
            "code=forged&state=wrong",
            "error=access_denied",
            f"code=replay&state={STATE}",
            f"error=access_denied&state={STATE}",
        ):
            self.assertGreaterEqual(get(self.port, query)[0], 400, query)
            self.assertEqual(uc_login.Callback.result, {"code": "real-code"}, query)
        self.assertTrue(uc_login.Callback.done.is_set())

    def test_provider_error_with_valid_state_ends_the_login(self):
        status, body = get(self.port, f"error=access_denied&error_description=nope&state={STATE}")
        self.assertEqual(status, 400)
        self.assertIn("access_denied", body)
        self.assertEqual(uc_login.Callback.result, {"error": "access_denied: nope"})
        self.assertTrue(uc_login.Callback.done.is_set())

    def test_reflected_message_is_html_escaped(self):
        _, body = get(self.port, f"error=%3Cscript%3E&state={STATE}")
        self.assertNotIn("<script>", body)


class BrowserCodeTest(unittest.TestCase):
    """browser_code end to end, with a fake browser driving the listener."""

    def run_login(self, drive, timeout_s: int = 10):
        """Run browser_code; `drive(port, state)` plays the browser's requests."""

        threads = []

        def fake_open(url):
            q = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query))
            port = urllib.parse.urlsplit(q["redirect_uri"]).port
            threads.append(threading.Thread(target=drive, args=(port, q["state"]), daemon=True))
            threads[0].start()
            return True

        try:
            with mock.patch.object(uc_login.webbrowser, "open", fake_open), \
                    mock.patch.object(uc_login, "CALLBACK_TIMEOUT_S", timeout_s), \
                    contextlib.redirect_stdout(io.StringIO()):
                return uc_login.browser_code(AUTHORIZE, "dummy-client", 0, "localhost")
        finally:
            for t in threads:
                t.join(10)  # let the fake browser finish recording before asserting

    def test_forged_callback_does_not_cancel_the_login(self):
        seen = []

        def drive(port, state):
            seen.append(get(port, "code=forged&state=wrong")[0])
            seen.append(get(port, "code=forged")[0])
            seen.append(get(port, f"code=real-code&state={state}")[0])

        code, redirect_uri, verifier, nonce = self.run_login(drive)
        self.assertEqual(code, "real-code")
        self.assertEqual(seen, [400, 400, 200])
        self.assertTrue(redirect_uri.startswith("http://localhost:"))
        self.assertTrue(verifier and nonce)

    def test_provider_error_with_valid_state_raises_after_forged_callback(self):
        def drive(port, state):
            get(port, "code=forged&state=wrong")
            get(port, f"error=access_denied&error_description=user%20said%20no&state={state}")

        with self.assertRaisesRegex(uc_login.LoginError, "access_denied: user said no"):
            self.run_login(drive)

    def test_only_forged_callbacks_time_out_instead_of_succeeding(self):
        def drive(port, state):
            get(port, "code=forged&state=wrong")

        with self.assertRaisesRegex(uc_login.LoginError, "no sign-in response within 1s"):
            self.run_login(drive, timeout_s=1)


if __name__ == "__main__":
    unittest.main()
