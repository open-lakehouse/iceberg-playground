"""Which env file and which variables recipes run with.

Each test copies the Justfiles and scripts/caller-env.py into a throwaway
directory with its own .env / .env.ecs, and puts fake `cargo`, `docker`, and
`curl` first on PATH; a fake scripts/uc-login.py stands in for the Keychain.
The fakes record their arguments and environment, so the tests see exactly
what a recipe would have handed the real tool. Every value is a dummy: nothing
here reads a real env file, token, or Keychain item, or touches the network.

    python3 -I -m unittest discover -s scripts/tests -p 'test_*.py'
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
JUST = shutil.which("just")

# Values only the local .env holds. None may reach a `just on ecs` run.
LOCAL_DOTENV = {
    "UC_URL": "http://local-dotenv.invalid:8181",
    "UC_TOKEN": "dummy-local-dotenv-token",
    "UC_ICEBERG_CATALOG": "local_catalog",
    "UC_AUTHORIZATION": "enable",
    "UC_RUNNING_IMAGE": "dummy/local-dotenv-image",
    "S3_ENDPOINT_URL": "http://local-dotenv-s3.invalid:9100",
    "LOCAL_ONLY_SETTING": "from-local-dotenv",
}
# .env.ecs sets a few keys and deliberately omits the rest.
ECS_DOTENV = {
    "PLAYGROUND_TARGET": "ecs",
    "UC_URL": "https://remote-ecs.invalid",
    "UC_TOKEN_SOURCE": "keychain",
    "UC_ICEBERG_CATALOG": "remote_catalog",
}
KEYCHAIN_TOKEN = "dummy-keychain-token"  # what the fake uc-login.py hands out
LOCAL_ADMIN_TOKEN = "dummy-local-admin-token"  # what the fake docker hands out

FAKE_TOOL = """\
#!{python}
# Fake {name}: records argv and environment, then answers like the real tool.
import json, os, sys
with open(os.path.join(os.environ["FAKE_LOG"], "calls.jsonl"), "a") as f:
    f.write(json.dumps({{"tool": "{name}", "argv": sys.argv[1:], "env": dict(os.environ)}}) + "\\n")
{answer}
"""
ANSWERS = {
    "cargo": "",
    # `compose exec ... ./bin/uc-admin-token` (UC_AUTHORIZATION=enable) and `compose ps`.
    "docker": 'print("{}" if "exec" in sys.argv else "dummy/compose-image")'.format(LOCAL_ADMIN_TOKEN),
    # _wait-uc and catalog-create only look at the status code.
    "curl": 'print("200", end="")',
}
FAKE_UC_LOGIN = """\
# Fake uc-login.py: never touches the Keychain.
import json, os, sys
with open(os.path.join(os.environ["FAKE_LOG"], "calls.jsonl"), "a") as f:
    f.write(json.dumps({{"tool": "uc-login", "argv": sys.argv[1:], "env": dict(os.environ)}}) + "\\n")
if sys.argv[1:] == ["token"]:
    print("{token}")
""".format(token=KEYCHAIN_TOKEN)


def dotenv(values):
    return "".join(f"{k}={v}\n" for k, v in values.items())


@unittest.skipUnless(JUST, "just is not installed")
class JustfileEnvTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="pg-just-"))
        self.addCleanup(shutil.rmtree, self.root, True)
        (self.root / "rust" / "examples").mkdir(parents=True)
        (self.root / "scripts" / "tests").mkdir(parents=True)
        (self.root / "bin").mkdir()
        (self.root / "log").mkdir()
        (self.root / "home").mkdir()
        shutil.copy(REPO / "Justfile", self.root / "Justfile")
        shutil.copy(REPO / "rust" / "Justfile", self.root / "rust" / "Justfile")
        shutil.copy(REPO / "scripts" / "caller-env.py", self.root / "scripts" / "caller-env.py")
        shutil.copy(REPO / ".env.ecs.example", self.root / ".env.ecs.example")
        (self.root / "scripts" / "uc-login.py").write_text(FAKE_UC_LOGIN)
        (self.root / "rust" / "examples" / "02_create_table.rs").write_text("fn main() {}\n")
        # `just test` runs scripts/tests; give the copy one passing test of its own.
        (self.root / "scripts" / "tests" / "test_ok.py").write_text(
            "import unittest\nclass T(unittest.TestCase):\n    def test_ok(self): pass\n"
        )
        for name, answer in ANSWERS.items():
            tool = self.root / "bin" / name
            tool.write_text(FAKE_TOOL.format(python=sys.executable, name=name, answer=answer))
            tool.chmod(0o755)
        (self.root / ".env").write_text(dotenv(LOCAL_DOTENV))
        (self.root / ".env.ecs").write_text(dotenv(ECS_DOTENV))

    def just(self, *args, extra_env=None, check=True):
        # A clean environment: none of the developer's own UC_* settings get in.
        env = {
            "PATH": os.pathsep.join(
                [str(self.root / "bin"), os.path.dirname(JUST), os.path.dirname(sys.executable), "/usr/bin", "/bin"]
            ),
            "HOME": str(self.root / "home"),
            "FAKE_LOG": str(self.root / "log"),
        }
        env.update(extra_env or {})
        result = subprocess.run(
            [JUST, *args], cwd=self.root, env=env, capture_output=True, text=True, timeout=120
        )
        if check and result.returncode != 0:
            self.fail(f"just {' '.join(args)} exited {result.returncode}:\n{result.stdout}\n{result.stderr}")
        return result

    def calls(self, tool):
        path = self.root / "log" / "calls.jsonl"
        lines = path.read_text().splitlines() if path.exists() else []
        return [c for c in map(json.loads, lines) if c["tool"] == tool]

    def only_cargo_env(self):
        cargo = self.calls("cargo")
        self.assertEqual(len(cargo), 1, cargo)
        return cargo[0]["env"]

    def assert_no_local_dotenv(self, env):
        for key, value in LOCAL_DOTENV.items():
            self.assertNotIn(value, env.values(), f"{key} from the local .env leaked")
        self.assertNotIn(LOCAL_ADMIN_TOKEN, env.values(), "the local admin token leaked")

    # ---- just on: the caller's environment -----------------------------------

    def test_on_keeps_every_caller_variable(self):
        caller = {
            "UC_TOKEN": "dummy-caller-token",  # e.g. Linux, no Keychain
            "UC_URL": "https://caller-override.invalid",  # beats .env.ecs too
            # The same value as the local .env: it is still the caller's.
            "UC_ICEBERG_CATALOG": LOCAL_DOTENV["UC_ICEBERG_CATALOG"],
            "CALLER_ONLY_SETTING": "from-caller",
        }
        self.just("on", "ecs", "rust::test", extra_env=caller)
        env = self.only_cargo_env()
        for key, value in caller.items():
            self.assertEqual(env.get(key), value, key)
        self.assertEqual(env["PLAYGROUND_ENV_FILE"], ".env.ecs")
        self.assertEqual(env["PLAYGROUND_TARGET"], "ecs")
        self.assertEqual(env["UC_TOKEN_SOURCE"], "keychain")
        for key in ("UC_AUTHORIZATION", "UC_RUNNING_IMAGE", "S3_ENDPOINT_URL", "LOCAL_ONLY_SETTING"):
            self.assertNotIn(key, env)
        # A caller token is used as is: no Keychain lookup.
        self.assertEqual(self.calls("uc-login"), [])

    def test_on_takes_unset_values_from_the_target_only(self):
        self.just("on", "ecs", "rust::test")
        env = self.only_cargo_env()
        self.assert_no_local_dotenv(env)
        self.assertEqual(env["UC_URL"], ECS_DOTENV["UC_URL"])
        self.assertEqual(env["UC_ICEBERG_CATALOG"], ECS_DOTENV["UC_ICEBERG_CATALOG"])
        self.assertNotIn("LOCAL_ONLY_SETTING", env)
        # The token is the one stored for the remote UC_URL.
        self.assertEqual(env["UC_TOKEN"], KEYCHAIN_TOKEN)
        lookups = [c["env"].get("UC_URL") for c in self.calls("uc-login") if c["argv"] == ["token"]]
        self.assertEqual(set(lookups), {ECS_DOTENV["UC_URL"]})

    def test_on_drops_the_token_derived_from_the_local_dotenv(self):
        # Blank UC_TOKEN + UC_AUTHORIZATION=enable locally: the dispatching just
        # reads the local admin token, which must not reach the remote run.
        (self.root / ".env").write_text(dotenv(dict(LOCAL_DOTENV, UC_TOKEN="")))
        self.just("on", "ecs", "rust::test")
        env = self.only_cargo_env()
        self.assert_no_local_dotenv(env)
        self.assertEqual(env["UC_TOKEN"], KEYCHAIN_TOKEN)

    def test_on_passes_recipe_arguments_through(self):
        self.just("on", "ecs", "rust::lesson", "02", "--recreate")
        cargo = self.calls("cargo")
        self.assertEqual(len(cargo), 1, cargo)
        self.assertEqual(cargo[0]["argv"], ["run", "--quiet", "--example", "02_create_table", "--", "--recreate"])
        self.assert_no_local_dotenv(cargo[0]["env"])

    def test_on_rejects_a_missing_or_odd_env_file(self):
        missing = self.just("on", "nope", "rust::test", check=False)
        self.assertEqual(missing.returncode, 1)
        self.assertIn("cp .env.ecs.example .env.nope", missing.stderr)
        odd = self.just("on", "../ecs", "rust::test", check=False)
        self.assertEqual(odd.returncode, 2)
        self.assertEqual(self.calls("cargo"), [])

    def test_on_refuses_stack_recipes(self):
        result = self.just("on", "ecs", "up", check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("current target is ecs", result.stderr)
        self.assertFalse([c for c in self.calls("docker") if "up" in c["argv"]])

    # ---- nested just calls keep the env file ---------------------------------

    def test_on_test_it_keeps_the_target_in_the_nested_call(self):
        # Root test-it re-enters just for rust::test-it. .env.ecs omits these
        # keys, so a nested call that searched for .env would fill them from it.
        self.just("on", "ecs", "test-it", "concurrent", "--nocapture")
        cargo = self.calls("cargo")
        self.assertEqual(len(cargo), 1, cargo)
        self.assertEqual(
            cargo[0]["argv"], ["test", "--test", "conformance", "--", "--include-ignored", "concurrent", "--nocapture"]
        )
        env = cargo[0]["env"]
        self.assert_no_local_dotenv(env)
        self.assertEqual(env["UC_URL"], ECS_DOTENV["UC_URL"])
        self.assertEqual(env["UC_TOKEN"], KEYCHAIN_TOKEN)
        # The remote target never asks the local compose stack for its image.
        self.assertEqual(self.calls("docker"), [])
        # _wait-uc polled the remote UC, not the local one.
        urls = [a for c in self.calls("curl") for a in c["argv"] if a.startswith("http")]
        self.assertTrue(urls and all(u.startswith(ECS_DOTENV["UC_URL"]) for u in urls), urls)

    def test_nested_calls_all_go_through_just_self(self):
        # Any recipe that re-enters just must pass the env file along, so the
        # only other use of just_executable() is `on` starting its new run.
        uses = []
        for justfile in (REPO / "Justfile", REPO / "rust" / "Justfile"):
            for n, line in enumerate(justfile.read_text().splitlines(), 1):
                if "just_executable()" in line and not line.lstrip().startswith("#"):
                    uses.append((justfile.relative_to(REPO).as_posix(), line.strip()))
        self.assertEqual(len(uses), 2, uses)
        self.assertRegex(uses[0][1], r"^just_self := quote\(just_executable\(\)\) \+ if env_file == \"\"")
        self.assertRegex(uses[1][1], r'^\{\{quote\(just_executable\(\)\)\}\} --dotenv-path "\$PWD/\.env\.\$name" "\$@"$')
        self.assertTrue(all(path == "Justfile" for path, _ in uses), uses)

    # ---- wire-log -------------------------------------------------------------

    def test_wire_log_runs_the_recipe_against_the_proxies(self):
        shutil.copy(REPO / "scripts" / "wire-log.py", self.root / "scripts" / "wire-log.py")
        ports = {"WIRE_LOG_REST_PORT": "0", "WIRE_LOG_S3_PORT": "0"}  # free ones, whatever else is running
        result = self.just("wire-log", "rust::lesson", "02", "--recreate", extra_env=ports)
        cargo = self.calls("cargo")
        self.assertEqual(len(cargo), 1, cargo)
        self.assertEqual(cargo[0]["argv"], ["run", "--quiet", "--example", "02_create_table", "--", "--recreate"])
        env = cargo[0]["env"]
        # The proxies, not the endpoints in .env: those are where the proxies forward.
        self.assertRegex(env["UC_URL"], r"^http://localhost:[1-9][0-9]*$")
        self.assertEqual(env["ICEBERG_REST_URI"], env["UC_URL"] + "/api/2.1/unity-catalog/iceberg")
        self.assertRegex(env["S3_ENDPOINT_URL"], r"^http://localhost:[1-9][0-9]*$")
        self.assertIn("-> local-dotenv.invalid:8181", result.stderr)
        self.assertIn("-> local-dotenv-s3.invalid:9100", result.stderr)
        # A failing recipe's exit status comes back through the proxies.
        failed = self.just("wire-log", "rust::lesson", "99", extra_env=ports, check=False)
        self.assertEqual(failed.returncode, 1, failed.stderr)
        self.assertIn("No lesson matching '99'", failed.stderr)

    def test_wire_log_is_local_only(self):
        result = self.just("on", "ecs", "wire-log", "rust::test", check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("current target is ecs", result.stderr)
        self.assertEqual(self.calls("cargo"), [])

    # ---- local runs are unchanged --------------------------------------------

    def test_local_test_it_uses_the_local_dotenv(self):
        self.just("test-it", "concurrent")
        env = self.only_cargo_env()
        for key in ("UC_URL", "UC_ICEBERG_CATALOG", "LOCAL_ONLY_SETTING", "S3_ENDPOINT_URL", "UC_RUNNING_IMAGE"):
            self.assertEqual(env.get(key), LOCAL_DOTENV[key], key)
        self.assertEqual(env["UC_TOKEN"], LOCAL_DOTENV["UC_TOKEN"])
        self.assertNotIn("PLAYGROUND_ENV_FILE", env)

    def test_local_admin_token_still_used_with_auth_enabled(self):
        # Blank UC_TOKEN + UC_AUTHORIZATION=enable: an admin token from the local
        # server. Since UC 0.8 the server keeps no token.txt; bin/uc-admin-token
        # signs a token with the server's key.
        local = dict(LOCAL_DOTENV, UC_TOKEN="")
        (self.root / ".env").write_text(dotenv(local))
        self.just("rust::test")
        self.assertEqual(self.only_cargo_env()["UC_TOKEN"], LOCAL_ADMIN_TOKEN)
        execs = [c["argv"] for c in self.calls("docker") if "exec" in c["argv"]]
        self.assertTrue(execs, "the admin token was not read from the unitycatalog container")
        for argv in execs:
            self.assertEqual(argv[argv.index("exec"):], ["exec", "-T", "unitycatalog", "./bin/uc-admin-token"])

    def test_test_needs_no_stack(self):
        local = dict(LOCAL_DOTENV, UC_AUTHORIZATION="disable")
        (self.root / ".env").write_text(dotenv(local))
        result = self.just("test")
        self.assertEqual([c["argv"] for c in self.calls("cargo")], [["test"]])
        self.assertEqual(self.calls("docker"), [])
        self.assertEqual(self.calls("curl"), [])
        self.assertIn("OK", result.stderr)  # the copy's scripts/tests ran


class CallerEnvTest(unittest.TestCase):
    """scripts/caller-env.py on its own, against a process with a known environment."""

    def run_helper(self, start_env, *pairs):
        sleeper = subprocess.Popen(
            [sys.executable, "-I", "-c", "import time; time.sleep(60)"], env=start_env, stdin=subprocess.DEVNULL
        )
        self.addCleanup(sleeper.wait)
        self.addCleanup(sleeper.kill)
        dump = "import json, os; print(json.dumps(dict(os.environ)))"
        out = subprocess.run(
            [sys.executable, "-I", str(REPO / "scripts" / "caller-env.py"), str(sleeper.pid), *pairs,
             "--", sys.executable, "-I", "-c", dump],
            env={"PATH": os.environ.get("PATH", ""), "SHOULD_NOT_PASS": "helper-env"},
            capture_output=True, text=True, timeout=30, check=True,
        )
        return json.loads(out.stdout)

    @unittest.skipUnless(sys.platform.startswith("linux") or sys.platform == "darwin", "Linux/macOS only")
    def test_hands_on_exactly_the_start_environment(self):
        start = {
            "PATH": os.environ.get("PATH", ""),
            "EMPTY_VALUE": "",
            "WITH_EQUALS": "a=b=c",
            "WITH_SPACES": "two words\tand a tab",
            "MULTILINE": "line one\nline two",
            "UC_TOKEN": "dummy-start-token",
        }
        env = self.run_helper(start, "PLAYGROUND_ENV_FILE=.env.ecs", "UC_TOKEN=dummy-override")
        # Set by the process that prints its environment, not passed to it:
        # macOS adds __CF_USER_TEXT_ENCODING, Python coerces a C locale (PEP 538).
        env.pop("__CF_USER_TEXT_ENCODING", None)
        env.pop("LC_CTYPE", None)
        self.assertEqual(env, dict(start, PLAYGROUND_ENV_FILE=".env.ecs", UC_TOKEN="dummy-override"))

    def test_usage_errors(self):
        helper = [sys.executable, "-I", str(REPO / "scripts" / "caller-env.py")]
        for args in ([], ["123"], ["abc", "--", "true"], [str(os.getpid()), "NOEQUALS", "--", "true"]):
            result = subprocess.run(helper + args, capture_output=True, text=True, timeout=30)
            self.assertEqual(result.returncode, 2, args)


if __name__ == "__main__":
    unittest.main()
