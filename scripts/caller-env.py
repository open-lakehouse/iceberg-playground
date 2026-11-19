#!/usr/bin/env python3
"""Run a command with the environment another process was started with.

    python3 -I scripts/caller-env.py PID [NAME=VALUE ...] -- COMMAND [ARG ...]

`just on <name> <recipe>` uses this. By the time a recipe runs, just has
filled in every variable from .env that the caller had not set, and has
exported its own (UC_TOKEN): inside the recipe, a variable the caller set and
one .env supplied look the same. The just process's startup environment still
tells them apart, so the recipe re-runs just with exactly that environment
(plus the NAME=VALUE pairs given here), and only the target's env file fills
the gaps.

Linux reads /proc/PID/environ; macOS asks the kernel (sysctl KERN_PROCARGS2,
as `ps -E` does). Anywhere else this exits with an error rather than fall back
to an environment that might carry .env values along.
"""

import ctypes
import os
import sys

CTL_KERN = 1
KERN_PROCARGS2 = 49


def startup_environ(pid):
    """The environment PID was started with, as a list of b"NAME=VALUE"."""
    if sys.platform.startswith("linux"):
        with open(f"/proc/{pid}/environ", "rb") as f:
            entries = f.read().split(b"\0")
    elif sys.platform == "darwin":
        entries = _darwin_environ(pid)
    else:
        raise OSError(f"reading another process's environment is not supported on {sys.platform}")
    # Skip anything that is not NAME=VALUE (e.g. the empty string after the last entry).
    return [e for e in entries if e.find(b"=") > 0]


def _darwin_environ(pid):
    # KERN_PROCARGS2: int argc, the exec path, NUL padding, argv[0..argc), then
    # the environment, ended by an empty string.
    libc = ctypes.CDLL(None, use_errno=True)
    mib = (ctypes.c_int * 3)(CTL_KERN, KERN_PROCARGS2, pid)
    size = ctypes.c_size_t(0)
    if libc.sysctl(mib, 3, None, ctypes.byref(size), None, 0) != 0:
        raise OSError(ctypes.get_errno(), f"sysctl(KERN_PROCARGS2, {pid}) failed")
    buf = ctypes.create_string_buffer(size.value)
    if libc.sysctl(mib, 3, buf, ctypes.byref(size), None, 0) != 0:
        raise OSError(ctypes.get_errno(), f"sysctl(KERN_PROCARGS2, {pid}) failed")
    data = buf.raw[: size.value]
    if len(data) < 4:
        raise OSError(f"sysctl(KERN_PROCARGS2, {pid}) returned no data")
    argc = int.from_bytes(data[:4], sys.byteorder)
    pos = data.index(b"\0", 4)  # end of the exec path
    while pos < len(data) and data[pos] == 0:
        pos += 1
    strings = data[pos:].split(b"\0")
    env = []
    for s in strings[argc:]:
        if not s:
            break
        env.append(s)
    return env


def main(argv):
    if "--" not in argv or len(argv) < 3:
        print(__doc__.strip().splitlines()[2].strip(), file=sys.stderr)
        return 2
    sep = argv.index("--")
    pid, extra, command = argv[1], argv[2:sep], argv[sep + 1 :]
    if not pid.isdigit() or not command:
        print("caller-env.py: need a numeric PID and a command after --", file=sys.stderr)
        return 2
    try:
        entries = startup_environ(int(pid))
    except OSError as e:
        print(f"caller-env.py: cannot read the environment of process {pid}: {e}", file=sys.stderr)
        return 1
    env = {}
    for entry in entries:
        name, _, value = entry.partition(b"=")
        env[name] = value
    for pair in extra:
        name, sep_, value = pair.partition("=")
        if not sep_ or not name:
            print(f"caller-env.py: expected NAME=VALUE, got {pair!r}", file=sys.stderr)
            return 2
        env[os.fsencode(name)] = os.fsencode(value)
    try:
        os.execvpe(command[0], command, env)
    except OSError as e:
        print(f"caller-env.py: cannot run {command[0]}: {e}", file=sys.stderr)
        return 127


if __name__ == "__main__":
    sys.exit(main(sys.argv))
