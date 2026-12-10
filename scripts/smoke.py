#!/usr/bin/env python3
"""Exercise the public Unix protocol against a separate service process."""

import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time


class Peer:
    def __init__(self, path, owner):
        self.connection = socket.socket(socket.AF_UNIX)
        self.connection.settimeout(5)
        self.connection.connect(str(path))
        self.reader = self.connection.makefile("rb")
        self.counter = 0
        self.hello = self.call("hello", owner=owner)

    def close(self):
        self.reader.close()
        self.connection.close()

    def send(self, op, **args):
        self.counter += 1
        message = {"id": self.counter, "op": op, "args": args}
        self.connection.sendall(json.dumps(message).encode("utf-8") + b"\n")
        return self.counter

    def receive(self):
        data = self.reader.readline(384 * 1024 + 1)
        assert data and data.endswith(b"\n"), ("incomplete response", len(data))
        return json.loads(data)

    def call(self, op, **args):
        request = self.send(op, **args)
        response = self.receive()
        assert request == response["id"] and "error" not in response, (op, response)
        return response["value"]


def readiness(process, paths):
    stop = time.monotonic() + 8
    while not all(path.exists() for path in paths):
        assert process.poll() is None, ("service exited", process.returncode)
        assert time.monotonic() < stop, "service did not bind both sockets"
        time.sleep(0.01)


def submit(peer, channel, token, deadline, operation="wait", retry=False, **spec):
    return peer.call("submit", channel=channel, token=token, deadline_ms=deadline,
                     retry=retry, work={"operation": operation, **spec})


def exercise(binary, root):
    data, control = root / "data", root / "ctrl"
    workdir = root / "work"
    process = subprocess.Popen(
        [str(binary), "serve", "-socket", str(data), "-control", str(control),
         "-workdir", str(workdir)], stdout=subprocess.DEVNULL,
    )
    try:
        readiness(process, [data, control])
        with ExitStack() as resources:
            def open_peer(path, owner):
                peer = Peer(path, owner)
                resources.callback(peer.close)
                return peer

            a = open_peer(data, "public-a")
            b = open_peer(data, "public-b")
            ops = open_peer(control, "public-operator")
            assert a.hello["pid"] == b.hello["pid"] == ops.hello["pid"] == process.pid
            assert a.hello["connection"] != b.hello["connection"]

            payload = "TimerWicket independent work"
            first = submit(a, "standard", "save", 2000, "publish", True,
                           input=payload, work_ms=15, fail_first=True)
            task = first["job"]["id"]
            assert submit(a, "standard", "save", 2000, "publish", True,
                          input=payload, work_ms=15, fail_first=True)["duplicate"]
            a_wait = a.send("wait", job=task, wait_ms=2500)
            a_ping = a.send("ping")
            responses = {reply["id"]: reply["value"] for reply in [a.receive(), a.receive()]}
            out = responses[a_wait]
            assert responses[a_ping]["connection"] == a.hello["connection"]
            assert out["status"] == "succeeded" and len(out["attempts"]) == 2
            assert out["attempts"][0]["result"]["code"] == "temporary"
            physical = workdir / "effects" / f"job-{task:020d}.txt"
            assert physical.read_bytes() == payload.encode("utf-8")
            assert out["attempts"][1]["result"]["sha256"] == hashlib.sha256(physical.read_bytes()).hexdigest()

            slow = submit(b, "background", "slow", 1800, work_ms=500)["job"]
            before = ops.call("sample")
            revision = ops.call("policy")["generation"]
            transition = ops.call(
                "transition",
                policy={"expected_generation": revision, "reason": "public smoke",
                        "routes": {"background": "high"}},
                wall={"expected_epoch": ops.call("ping")["clock"]["clock_epoch"],
                      "offset_ms": -90000, "reason": "public display projection"},
            )
            assert transition["policy"]["revision"]["generation"] == revision + 1
            assert transition["clock"]["tick_ns"] >= transition["before"]["tick_ns"]
            assert transition["clock"]["wall"] < transition["before"]["wall"]
            short = submit(a, "background", "fast", 1200, work_ms=4)["job"]
            observed = a.call("wait", job=short["id"], wait_ms=1500)
            assert observed["status"] == "succeeded" and observed["attempts"][0]["lane"] == "high"
            assert b.call("status", job=slow["id"])["deadline_tick_ns"] == slow["deadline_tick_ns"]
            b.call("cancel", job=slow["id"])

            ops.call("arm_gate", name="smoke-hold", hold_ms=4000)
            stuck = submit(a, "standard", "stuck", 3000, "publish", True,
                           input="smoke withdrawal", gate="smoke-hold",
                           gate_phase="before_effect")["job"]
            stuck_wait = a.send("wait", job=stuck["id"], wait_ms=3000)
            stop = time.monotonic() + 5
            while not any(gate["name"] == "smoke-hold" and gate["waiting"] == 1
                          for gate in ops.call("gates")):
                assert time.monotonic() < stop, "worker did not reach the gate"
                time.sleep(0.01)
            pulled = ops.call("withdraw_attempt", job=stuck["id"], attempt=1)
            assert pulled["withdrawn"] and pulled["job"]["status"] == "backoff"
            assert pulled["job"]["attempts"][0]["withdrawn"]
            assert not ops.call("withdraw_attempt", job=stuck["id"], attempt=1)["withdrawn"]
            ops.call("release_gate", name="smoke-hold")
            reply = a.receive()
            assert reply["id"] == stuck_wait and "error" not in reply, reply
            final = reply["value"]
            assert final["status"] == "succeeded" and len(final["attempts"]) == 2
            assert final["attempts"][0]["withdrawn"]
            assert final["attempts"][0]["result"]["code"] == "interrupted"
            stuck_file = workdir / "effects" / f"job-{stuck['id']:020d}.txt"
            assert stuck_file.read_bytes() == b"smoke withdrawal"

            after = ops.call("sample")
            assert before["process"]["start_ticks"] == after["process"]["start_ticks"] > 0
            assert after["process"]["pid"] == process.pid
            assert after["process"]["threads"] > 0 and after["process"]["open_fds"] >= 5
            assert after["process"]["write_syscalls"] > before["process"]["write_syscalls"] > 0
            assert b.call("ping")["connection"] == b.hello["connection"]
            print(json.dumps({"case": "public_smoke", "pid": process.pid, "job": task,
                              "attempts": len(out["attempts"]),
                              "sockets": [a.hello["connection"], b.hello["connection"]],
                              "promotion_generation": transition["policy"]["revision"]["generation"],
                              "physical_sha256": out["attempts"][1]["result"]["sha256"],
                              "process_write_syscalls": after["process"]["write_syscalls"]}))
    finally:
        if process.poll() is None:
            process.terminate()
        try:
            exit_code = process.wait(timeout=7)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise
        assert exit_code == 0, ("service shutdown exit", exit_code)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="tw-public-", dir="/tmp") as directory:
        exercise(args.binary.resolve(), Path(directory))


if __name__ == "__main__":
    main()
