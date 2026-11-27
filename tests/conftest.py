"""Test harness: drives the two containers from the host with docker compose."""
import json
import os
import subprocess
import time

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PROJECT = "sharedclip"
IMAGE = "sharedclip:latest"


def run(cmd, check=True, timeout=600, input=None):
    p = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=timeout, input=input)
    if check and p.returncode != 0:
        raise AssertionError(f"{' '.join(cmd)} failed ({p.returncode}):\n{p.stdout}\n{p.stderr}")
    return p


def compose(*args, check=True, timeout=600):
    return run(["docker", "compose", *args], check=check, timeout=timeout)


def sh(node, script, check=True, timeout=600):
    return run(["docker", "compose", "exec", "-T", node, "sh", "-c", script], check=check, timeout=timeout)


def clip(node, *args, check=True, timeout=120):
    return run(["docker", "compose", "exec", "-T", node, "clipboard", *args], check=check, timeout=timeout)


def items(node):
    return json.loads(clip(node, "list", "--json").stdout)


def ids(node):
    return sorted(i["id"] for i in items(node))


def jobs(node):
    return json.loads(clip(node, "jobs", "--json").stdout)


def job(node, jid):
    return next(j for j in jobs(node) if j["job"] == jid)


def stats(node):
    return json.loads(clip(node, "debug", "stats").stdout)


def logs(node):
    return compose("logs", "--no-log-prefix", node).stdout


def wait_until(fn, timeout=30.0, interval=0.1, msg="condition"):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = fn()
            if last:
                return last
        except (AssertionError, StopIteration, json.JSONDecodeError):
            pass
        time.sleep(interval)
    raise AssertionError(f"timed out after {timeout}s waiting for {msg} (last={last!r})")


def ready(node):
    p = clip(node, "debug", "stats", check=False)
    return p.returncode == 0


def connected(node):
    s = stats(node)
    return s["out_connected"] and s["in_connected"]


def wait_ready(*nodes, peers=True):
    for n in nodes:
        wait_until(lambda: ready(n), 30, msg=f"{n} ready")
    if peers:
        for n in nodes:
            wait_until(lambda: connected(n), 30, msg=f"{n} connected")


def kill(node):
    compose("kill", "-s", "SIGKILL", node)


def start(node):
    compose("start", node)


def stop(node):
    compose("stop", "-t", "5", node)


def volume_tool(node, *args):
    """Run waltool against a stopped node's data volume."""
    return run(["docker", "run", "--rm", "-v", f"{PROJECT}_data_{node}:/data", IMAGE,
                "python3", "/opt/clip/waltool.py", *args])


def sha256(node, path):
    return sh(node, f"sha256sum {path}").stdout.split()[0]


@pytest.fixture(scope="session", autouse=True)
def image():
    compose("build", timeout=900)
    yield
    if not os.environ.get("CLIP_KEEP"):
        compose("down", "-v", "-t", "2", check=False)


@pytest.fixture
def cluster():
    compose("down", "-v", "-t", "1", check=False)
    compose("up", "-d")
    wait_ready("a", "b")
    yield


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    outcome = yield
    rep = outcome.get_result()
    if rep.when == "call" and rep.failed:
        for n in ("a", "b"):
            p = compose("logs", "--no-log-prefix", "--tail", "40", n, check=False)
            rep.sections.append((f"clipd {n} log", p.stdout + p.stderr))
            p = clip(n, "debug", "stats", check=False)
            rep.sections.append((f"clipd {n} stats", p.stdout + p.stderr))
