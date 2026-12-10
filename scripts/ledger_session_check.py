#!/usr/bin/env python3
"""Black-box verification for stable deadline-ledger review sessions (X07).

Drives the built timerwicket binary over its Unix JSONL sockets and checks:
  * first page opens a frozen complete account (remaining / ownership / reason)
  * cancel + route change + new submissions between pages do not shift pages
  * old pages stay byte-identical; new views show latest state
  * filter mismatch / bogus cursor / released or evicted observation are rejected
  * retention is bounded (LRU) and the scheduler keeps running
  * the `timerwicket ledger` CLI uses the stable session flow
"""
import json
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path


class Peer:
    def __init__(self, path, owner):
        self.conn = socket.socket(socket.AF_UNIX)
        self.conn.settimeout(8)
        self.conn.connect(str(path))
        self.reader = self.conn.makefile("rb")
        self.counter = 0
        self.hello = self.call("hello", owner=owner)

    def close(self):
        try:
            self.reader.close()
            self.conn.close()
        except OSError:
            pass

    def send(self, op, **args):
        self.counter += 1
        msg = {"id": self.counter, "op": op, "args": args}
        self.conn.sendall(json.dumps(msg).encode() + b"\n")
        return self.counter

    def receive(self):
        data = self.reader.readline(512 * 1024 + 1)
        assert data and data.endswith(b"\n"), ("incomplete response", data[:200])
        return json.loads(data)

    def raw(self, op, **args):
        rid = self.send(op, **args)
        resp = self.receive()
        assert resp["id"] == rid, (rid, resp)
        return resp

    def call(self, op, **args):
        resp = self.raw(op, **args)
        assert "error" not in resp, (op, resp.get("error"))
        return resp["value"]

    def expect_error(self, op, code, **args):
        resp = self.raw(op, **args)
        err = resp.get("error")
        assert err and err.get("code") == code, (op, code, resp)
        return err


def wait_ready(paths, proc):
    deadline = time.monotonic() + 10
    while not all(Path(p).exists() for p in paths):
        assert proc.poll() is None, ("server exited early", proc.returncode)
        assert time.monotonic() < deadline, "sockets never appeared"
        time.sleep(0.01)


def main():
    binary = Path(sys.argv[1] if len(sys.argv) > 1 else "/tmp/timerwicket")
    assert binary.exists(), binary
    root = Path(tempfile.mkdtemp(prefix="tw-x07-check-", dir="/tmp"))
    data_sock = root / "data"
    ctrl_sock = root / "control"
    workdir = root / "work"
    proc = subprocess.Popen(
        [str(binary), "serve", "-socket", str(data_sock), "-control", str(ctrl_sock),
         "-workdir", str(workdir)],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    checks = []

    def check(name, cond, detail=""):
        checks.append((name, bool(cond)))
        print(f"{'PASS' if cond else 'FAIL'}  {name}" + (f"  :: {detail}" if detail and not cond else ""))
        if not cond:
            raise AssertionError(f"{name}: {detail}")

    try:
        wait_ready([data_sock, ctrl_sock], proc)
        with ExitStack() as stack:
            ops = stack.enter_context(_peer(ctrl_sock, "ops"))
            rev = stack.enter_context(_peer(data_sock, "rev"))

            # Pause regular + high so standard jobs stay queued with an
            # explicit blocking reason instead of racing the scheduler.
            pol = ops.call("apply", expected_generation=1, reason="x07 review setup",
                           lanes={
                               "regular": {"workers": 2, "paused": True, "queue_limit": 128},
                               "high": {"workers": 2, "paused": True, "queue_limit": 128},
                           })
            check("pause policy generation", pol["revision"]["generation"] == 2, pol)

            tokens = [f"rev-token-{i}" for i in range(1, 8)]
            ids = []
            for i, tok in enumerate(tokens, 1):
                job = rev.call("submit", token=tok, channel="standard", deadline_ms=60000,
                               retry=False, work={"operation": "wait", "work_ms": 1000})["job"]
                ids.append(job["id"])
            check("seven jobs accepted", ids == list(range(1, 8)), ids)

            # Reference account at T0 via a wide page (independent view).
            ref = ops.call("deadline_ledger", limit=128)
            check("reference page has 7 rows", ref["selected"] == 7 and len(ref["entries"]) == 7, ref.get("selected"))
            ref_keys = [(r["cursor"]["deadline_tick_ns"], r["cursor"]["job"]) for r in ref["entries"]]
            check("reference order is deadline order", ref_keys == sorted(ref_keys), ref_keys)
            ref_ids = [j for _, j in ref_keys]
            ref_by_id = {r["cursor"]["job"]: r for r in ref["entries"]}
            ref_tick = ref["reading"]["tick_ns"]

            # The reviewer opens the real multi-page session: page 1 size 2.
            p1 = ops.call("deadline_ledger", limit=2)
            check("page1 is a session", bool(p1.get("session") and p1["session"]["id"]), p1)
            sid = p1["session"]["id"]
            check("page1 shape", p1["selected"] == 7 and len(p1["entries"]) == 2 and p1["more"] is True, p1)
            check("page1 cursor carries session", p1["next"].get("session") == sid and
                  p1["next"]["job"] == p1["entries"][-1]["cursor"]["job"], p1["next"])
            check("page1 frozen attribution/reason", all(
                r["owner"] == "rev" and r["state"] == "queued" and r["capacity"] == "paused"
                and r["booked_lane"] == "regular" and r["current_route"] == "regular"
                and r["remaining_ns"] > 0 for r in p1["entries"]), p1["entries"])
            check("session descriptor budget", p1["session"]["total"] == 7 and p1["session"]["max_views"] >= 32
                  and p1["session"]["filter"] == {}, p1["session"])
            page1_entries = json.loads(json.dumps(p1["entries"]))
            page1_reading = dict(p1["reading"])
            page1_gen = p1["policy_generation"]

            # --- Mutations happen while later pages are unread ---
            canceled_id = p1["entries"][0]["cursor"]["job"]
            canc = rev.call("cancel", job=canceled_id)
            check("cancel accepted", canc["accepted"] is True and canc["job"]["status"] == "canceled", canc)
            route = ops.call("apply", expected_generation=2, reason="x07 reroute standard to high",
                             routes={"standard": "high"})
            check("route generation", route["revision"]["generation"] == 3, route)
            for i in range(8, 11):
                j = rev.call("submit", token=f"rev-new-{i}", channel="standard", deadline_ms=60000,
                             work={"operation": "wait", "work_ms": 1000})["job"]
                check(f"new job {i} id", j["id"] == i, j["id"])

            # Continue the SAME session to the end, two rows per page.
            open_gen = p1["policy_generation"]
            collected = list(p1["entries"])
            ticks = {p1["reading"]["tick_ns"]}
            gens = {p1["policy_generation"]}
            page = p1
            pages = 1
            while page["more"]:
                page = ops.call("deadline_ledger", session=sid, after=page["next"], limit=2)
                pages += 1
                ticks.add(page["reading"]["tick_ns"])
                gens.add(page["policy_generation"])
                collected.extend(page["entries"])
            check("four pages for seven rows", pages == 4, pages)
            check("all session pages share the frozen reading", ticks == {page1_reading["tick_ns"]}, ticks)
            check("all session pages keep the opening generation", gens == {open_gen}, (gens, open_gen))
            got_ids = [r["cursor"]["job"] for r in collected]
            check("session delivers exactly the T0 batch", got_ids == ref_ids, (got_ids, ref_ids))
            check("no duplicate rows", len(set(got_ids)) == len(got_ids), got_ids)
            for row in collected:
                want = ref_by_id[row["cursor"]["job"]]
                # Two independently opened T0 views freeze their own opening
                # margin and handle id; everything else (attribution, routing,
                # blocking reason, acceptance) must agree. The main session's
                # own margin immutability is checked by the page-1 re-read and
                # by the Go store deep-equality test.
                identity_fields = ("state", "channel", "booked_lane", "current_route",
                                   "owner", "capacity", "accepted_generation", "attempts",
                                   "held_slot", "effect_committed", "eligible_tick_ns",
                                   "accepted_tick_ns")
                mismatch = {k: (row.get(k), want.get(k)) for k in identity_fields if row.get(k) != want.get(k)}
                cursor_keys = ("deadline_tick_ns", "job")
                cursor_mismatch = {k: (row["cursor"].get(k), want["cursor"].get(k)) for k in cursor_keys
                                   if row["cursor"].get(k) != want["cursor"].get(k)}
                check(f"frozen row {row['cursor']['job']} identity fields",
                      not mismatch and not cursor_mismatch, (mismatch, cursor_mismatch))
                check(f"frozen row {row['cursor']['job']} margin captured", row["remaining_ns"] > 0)
            frozen_canceled = next(r for r in collected if r["cursor"]["job"] == canceled_id)
            check("canceled job stays frozen as queued/paused",
                  frozen_canceled["state"] == "queued" and frozen_canceled["capacity"] == "paused",
                  frozen_canceled)

            # Re-reading page one of the old observation after mutations is identical.
            reread = ops.call("deadline_ledger", session=sid, limit=2)
            check("old page1 entries immutable", reread["entries"] == page1_entries,
                  (reread["entries"], page1_entries))
            check("old page1 reading immutable", reread["reading"] == page1_reading, reread["reading"])
            check("old page1 generation immutable", reread["policy_generation"] == page1_gen)

            # A brand-new view reflects latest state (new stable session).
            fresh = ops.call("deadline_ledger", limit=128)
            check("fresh view is a new session", fresh["session"]["id"] != sid, fresh["session"])
            fresh_ids = {r["cursor"]["job"] for r in fresh["entries"]}
            check("fresh view drops canceled job", canceled_id not in fresh_ids, fresh_ids)
            check("fresh view includes three new jobs", {8, 9, 10} <= fresh_ids, fresh_ids)
            check("fresh view sees generation 3", fresh["policy_generation"] == 3, fresh["policy_generation"])
            std_rows = [r for r in fresh["entries"] if r["channel"] == "standard"]
            check("fresh view sees reroute (booked+current high)",
                  all(r["booked_lane"] == "high" and r["current_route"] == "high" for r in std_rows), std_rows)
            live = ops.call("deadline_ledger", live=True, limit=128)
            check("live mode has no session", not live.get("session") and not live.get("session_id"), live)
            check("live mode matches latest count", live["selected"] == 9, live["selected"])

            # Explicit rejection: different filters on continuation.
            ops.expect_error("deadline_ledger", "ledger_filter_mismatch",
                            session=sid, channel="urgent", limit=2)
            ops.expect_error("deadline_ledger", "ledger_filter_mismatch",
                            session=sid, state="running", limit=2)
            ops.expect_error("deadline_ledger", "ledger_filter_mismatch",
                            session=sid, within_ms=1000, limit=2)
            # Explicit rejection: cursor not belonging to the observation.
            ops.expect_error("deadline_ledger", "ledger_cursor_invalid",
                            session=sid, after={"deadline_tick_ns": 1 << 60, "job": 424242}, limit=2)
            # Alias handle names are accepted.
            alias_open = ops.call("ledger_open", limit=1)
            alias_id = alias_open["session"]["id"]
            via_view = ops.call("deadline_ledger", view=alias_id, limit=1)
            check("view alias resumes session", via_view["session"]["id"] == alias_id, via_view.get("session"))
            via_sid = ops.call("deadline_ledger", session_id=alias_id, after=via_view["next"], limit=1)
            check("session_id alias advances", len(via_sid["entries"]) == 1 and via_sid["session"]["id"] == alias_id)
            # Closing the observation invalidates it.
            closed = ops.call("ledger_close", session=sid)
            check("ledger_close reports closed", closed["closed"] is True and closed["session"] == sid, closed)
            ops.expect_error("deadline_ledger", "ledger_observation_expired", session=sid)

            # Finite retention: read the bound, churn past it, oldest is evicted.
            views_before = ops.call("ledger_views")
            max_views = views_before["max_views"]
            check("retention bound exposed and finite", 1 <= max_views <= 256 and views_before["retained"] <= max_views, views_before)
            oldest = views_before["views"][0]["id"]  # list is creation-ordered
            for _ in range(max_views + 5):
                ops.call("ledger_open", limit=1)
            views_after = ops.call("ledger_views")
            check("retention stays bounded after churn", views_after["retained"] <= max_views
                  and len(views_after["views"]) == views_after["retained"], views_after)
            ops.expect_error("deadline_ledger", "ledger_observation_expired", session=oldest)

            # Scheduling still proceeds despite all retention churn: a short
            # background job on the untouched bulk lane runs to completion.
            bg = rev.call("submit", token="bg-after-churn", channel="background", deadline_ms=5000,
                          work={"operation": "wait", "work_ms": 30})["job"]
            done = rev.call("wait", job=bg["id"], wait_ms=4000)
            check("scheduler continues after retention churn", done["status"] == "succeeded", done["status"])

        # CLI end-to-end (separate process, its own connection/session).
        cli = subprocess.run([str(binary), "ledger", "-socket", str(ctrl_sock), "-limit", "10", "-timeout", "8s"],
                            capture_output=True, text=True, timeout=20)
        check("cli ledger exits 0", cli.returncode == 0, cli.stderr[-800:])
        if cli.returncode == 0:
            report = json.loads(cli.stdout)
            check("cli report is stable session", report.get("stable") is True and bool(report.get("session", {}).get("id")),
                  {k: report.get(k) for k in ("stable", "session", "entries")})
            check("cli collected rows", report["entries"] >= 9 and len(report["pages"]) >= 1, report["entries"])
            check("cli summary present", "summary" in report and "waiting_by_reason" in report["summary"])
            check("cli no revision drift across frozen pages", report["changing_revision"] is False,
                  report.get("changing_revision"))
        cli_live = subprocess.run([str(binary), "ledger", "-socket", str(ctrl_sock), "-live", "-limit", "10", "-timeout", "8s"],
                                  capture_output=True, text=True, timeout=20)
        check("cli ledger -live exits 0", cli_live.returncode == 0, cli_live.stderr[-800:])
        if cli_live.returncode == 0:
            live_report = json.loads(cli_live.stdout)
            check("cli -live reports no stable session", live_report.get("stable") is False
                  and not live_report.get("session"), {k: live_report.get(k) for k in ("stable", "session")})

    finally:
        if proc.poll() is None:
            proc.terminate()
        try:
            rc = proc.wait(timeout=7)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise
        if rc != 0:
            print("server exit code:", rc)
            if proc.stdout:
                print(proc.stdout.read().decode(errors="replace")[-2000:])

    passed = sum(1 for _, ok in checks if ok)
    print(json.dumps({"case": "x07_ledger_session_review", "passed": passed, "total": len(checks)}))
    if passed != len(checks):
        sys.exit(1)


class _peer:
    def __init__(self, path, owner):
        self.peer = Peer(path, owner)

    def __enter__(self):
        return self.peer

    def __exit__(self, *exc):
        self.peer.close()


if __name__ == "__main__":
    main()
