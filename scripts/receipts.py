#!/usr/bin/env python3
"""Exercise publish receipt reservations against a live service process."""

import argparse
import json
from pathlib import Path
import subprocess
import tempfile
import time

import smoke


def wait_status(peer, job, status, budget_ms=3000):
    deadline = time.monotonic() + budget_ms / 1000
    while time.monotonic() < deadline:
        view = peer.call("status", job=job)
        if view["status"] == status:
            return view
        time.sleep(0.01)
    raise AssertionError(("status never reached", status, peer.call("status", job=job)))


def main_case(binary, root):
    data, control = root / "data", root / "ctrl"
    workdir = root / "work"
    process = subprocess.Popen(
        [str(binary), "serve", "-socket", str(data), "-control", str(control),
         "-workdir", str(workdir)], stdout=subprocess.DEVNULL,
    )
    try:
        smoke.readiness(process, [data, control])
        a = smoke.Peer(data, "receipt-a")
        b = smoke.Peer(data, "receipt-b")
        ops = smoke.Peer(control, "receipt-operator")
        try:
            payload = "reserved effect body"
            info = smoke.submit(a, "urgent", "reserved", 1500, "publish",
                                receipt_ms=90000, input=payload)
            job = info["job"]
            assert job["token"] == "reserved" and job["status"] == "queued"
            again = smoke.submit(a, "urgent", "reserved", 1500, "publish",
                                 receipt_ms=90000, input=payload)
            assert again["duplicate"] and again["job"]["id"] == job["id"]
            try:
                smoke.submit(a, "urgent", "reserved", 1500, "publish",
                             receipt_ms=90000, input="changed body")
            except AssertionError as failure:
                assert failure.args[0][1]["error"]["code"] == "conflict", failure
            else:
                raise AssertionError("changed body was accepted as a duplicate")
            foreign = smoke.submit(b, "urgent", "reserved", 1500, "publish",
                                   receipt_ms=90000, input=payload)
            assert foreign["job"]["id"] != job["id"]
            assert not foreign["duplicate"]
            try:
                b.call("status", job=job["id"])
            except AssertionError as failure:
                assert failure.args[0][1]["error"]["code"] == "unknown_job", failure
            else:
                raise AssertionError("another owner read the reserved job")
            b.call("wait", job=foreign["job"]["id"], wait_ms=2000)

            final = a.call("wait", job=job["id"], wait_ms=2000)
            assert final["status"] == "succeeded"
            assert final["receipt_until_tick_ns"] > final["terminal_tick_ns"]
            physical = workdir / "effects" / f"job-{job['id']:020d}.txt"
            assert physical.read_bytes() == payload.encode("utf-8")

            # Fill history past the limit with unrelated terminal jobs and
            # confirm the reservation survives ordinary eviction.
            for index in range(20):
                filler = smoke.submit(b, "standard", f"filler-{index}", 500, "wait", work_ms=1)
                b.call("wait", job=filler["job"]["id"], wait_ms=700)
            assert a.call("status", job=job["id"])["status"] == "succeeded"
            before_effects = len(list((workdir / "effects").glob("job-*.txt")))
            again = smoke.submit(a, "urgent", "reserved", 1500, "publish",
                                 receipt_ms=90000, input=payload)
            assert again["duplicate"]
            assert len(list((workdir / "effects").glob("job-*.txt"))) == before_effects

            overview = ops.call("overview")
            assert overview["receipts"] >= 1
            try:
                a.call("cancel", job=job["id"])
            except AssertionError:
                pass

            print(json.dumps({"case": "receipt_hold", "job": job["id"],
                              "receipt_until": final["receipt_until_tick_ns"],
                              "effects": len(list((workdir / "effects").glob("job-*.txt")))}))
        finally:
            a.close()
            b.close()
            ops.close()
    finally:
        if process.poll() is None:
            process.terminate()
        exit_code = process.wait(timeout=7)
        assert exit_code == 0, ("service shutdown exit", exit_code)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="tw-receipts-", dir="/tmp") as directory:
        main_case(args.binary.resolve(), Path(directory))


if __name__ == "__main__":
    main()
