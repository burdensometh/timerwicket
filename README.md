# TimerWicket

TimerWicket dispatches synthetic synchronous operations to resident workers. Clients use a Unix socket to submit, wait for, inspect, and cancel jobs on one connection. A separate Unix socket exposes policy updates, the deadline ledger, physical work gates, sample windows, and event history. Go 1.24 and Linux are required. There are no external Go modules.

```sh
go test ./...
go build -trimpath -o /tmp/timerwicket ./cmd/timerwicket
python3 -B scripts/smoke.py --binary /tmp/timerwicket

run=$(mktemp -d /tmp/tw.XXXXXX)
/tmp/timerwicket serve -socket "$run/data" -control "$run/control" -workdir "$run/work" &
server=$!
/tmp/timerwicket run -socket "$run/data" -channel background -deadline 900 \
  -operation publish -input 'example' -retry -fail-first
/tmp/timerwicket ledger -socket "$run/control" -limit 128
/tmp/timerwicket trace -workdir "$run/work" -verify-files
kill "$server"
wait "$server"
```

Use a fresh private run directory. The process creates `inputs` and `effects` under the work directory. To exercise `check_file`, place regular input files of at most 256 KiB in `inputs`. `publish` stages up to 4096 bytes and commits one file per job. The run allows up to 8192 committed effects. The append-only worker observation rotates at 4 MiB and retains one previous file. Socket files have mode 0600. The organization of local clients into identities is cooperative within that trusted user. Reusing an owner on a new connection gives access to the same retained jobs. The process has no cross-restart job history.

## Protocol

Send UTF-8 JSON objects terminated by newline. Requests have a positive connection-local `id`, an `op`, and an optional `args` object. Responses echo the request ID and supply `value` or an `error` object with a machine-readable `code`. Outstanding replies can arrive out of order. Assign each request a fresh ID. Open the connection with `hello` and a lowercase `owner`. `ping` works before hello and contains the actual PID and connection number. The service limits frames to 16 KiB and outstanding requests to 24 per connection.

```json
{"id":1,"op":"hello","args":{"owner":"local-client"}}
{"id":2,"op":"submit","args":{"token":"first","channel":"urgent","deadline_ms":1000,"retry":true,"work":{"operation":"wait","work_ms":20,"fail_first":true}}}
{"id":3,"op":"status","args":{"job":1}}
{"id":4,"op":"wait","args":{"job":1,"wait_ms":1100}}
```

The data socket also accepts `cancel` and `list`. For a retained token, submitting the same request again returns the original ID without adding work. Duplicate tokens with a different body receive `conflict`. A lost or slow receiving connection does not cancel already accepted jobs. An explicit wait budget is separate from the job deadline.

### Request deadlines and effects

The request deadline is frozen at admission in elapsed process nanoseconds. Changes to the application wall projection do not affect it. Queued work may change lanes during a policy update. In-flight work continues to occupy the lane where it started. A deadline or explicit cancel can terminate a running job even while the worker is still winding down. Its slot is released at physical completion. In-flight publication that has already passed the commit decision remains successful and yields the committed file. The file may exist before the reply is delivered.

The window for new execution is half-open. A new attempt or effect requires time strictly before the deadline. If the chosen operation fails temporarily on its first attempt, a job that opted in can try exactly once more. Its original backoff and minimum launch budget govern the retry, and it keeps the original deadline. Current routing and capacity determine where the retry waits and runs. The new occupant and an earlier attempt have distinct attempt numbers. `attempts.jsonl` records physical work independently of socket replies.

Pass `gate` and `gate_phase` with a work request to use an operator-controlled gate. Gate phases are `before_effect` for published files and `before_result` for any operation. The latter phase can deliberately hold a result after a file already exists. Gate inspection reports arrivals and active waiters.

### Live control operations

| Operation | Arguments and result |
| --- | --- |
| `policy`, `policy_history` | Current policy or revision page. History accepts `after` and `limit`. |
| `preview`, `apply` | Partial policy, `expected_generation`, and `reason`. Lane overrides are complete for each named lane. |
| `rollback` | `expected_generation`, `target_generation`, and `reason`. Emits a new revision. |
| `set_wall`, `clock_history` | Set a signed `offset_ms` with a reason, or page retained clock epochs. The host clock is untouched. |
| `transition` | One object with `policy` (same as apply) and `wall` (offset, `expected_epoch`, and reason). |
| `overview`, `jobs`, `inspect_job` | Scheduler counters or individual receipts across client identities. |
| `deadline_ledger` | Active jobs ordered by deadline. Supports channel, lane, state, horizon, and a page cursor. A first request opens a frozen review session; continuing with the returned session cursor reads the same first-page account. `"live":true` or a bare cursor keeps the legacy live view. |
| `ledger_open`, `ledger_close`, `ledger_views` | Explicitly open a frozen ledger observation (same arguments as `deadline_ledger`), release one handle, or list retained observations and the finite retention budget. Aliases: `ledger_view`/`ledger_snapshot`, `ledger_release`/`ledger_forget_view`, `ledger_sessions`. |
| `events`, `watch_events` | Bounded event pages with an `after` cursor, optional filters, and optional `wait_ms` for watch. |
| `sample`, `samples`, `compare_samples` | Live Linux process data, retained observations, and exact counter deltas using sequence endpoints. |
| `latencies`, `connections` | Fixed bucket elapsed-time distributions and current connection pressure. |
| `arm_gate`, `release_gate`, `forget_gate`, `gates` | Named controlled pauses with `hold_ms` on arm. Awaiting work continues on release or loses its authorization if canceled. |

```sh
/tmp/timerwicket call -socket "$run/control" -op apply \
  -json '{"expected_generation":1,"reason":"priority test","routes":{"background":"high"}}'
/tmp/timerwicket capture -socket "$run/control" -duration 3s
/tmp/timerwicket exercise -socket "$run/data" -clients 2 -jobs 30 -window 3
```

The observation ring can report an overwritten cursor. A bare ledger cursor is a live view; a session-backed ledger read is a frozen account (see below). A capture window returns both process sample endpoints and any event retention gap. Linux kernel counts and timing are separate from application observations and display timestamps.

### Stable ledger review sessions

An operator paging the backlog over several pages can lose the thread when canceling a job, a worker claiming one, or a policy update rerouting queued work changes the live ordering between pages. `deadline_ledger` therefore supports a retained review session that freezes the complete filtered account at the first page.

Open a session with a first request that has no cursor and no handle:

```json
{"id":1,"op":"deadline_ledger","args":{"limit":2}}
```

The page carries a `session` descriptor (`id`, frozen `reading`, `policy_generation`, `filter`, `total`, retention budget) and a `next` cursor whose `session` field names the observation. Every row is an independent value copy of the account at opening time, including `remaining_ns` (the margin then), `owner`, `channel`, `booked_lane`, `current_route` and `accepted_generation` (attribution), and `capacity` (the blocking reason: `paused`, `global_capacity`, `lane_capacity`, `eligible`, `backoff`, or `in_flight`). Continue with the returned handle and cursor:

```json
{"id":2,"op":"deadline_ledger","args":{"session":"lv-1","after":{"deadline_tick_ns":123,"job":7,"session":"lv-1"},"limit":2}}
```

All pages of one session return the same frozen reading and generation, deliver each row exactly once in opening order, and never mutate an already delivered page. Re-requesting the first page with `session` and no `after` returns the identical page. A new request without a handle opens a fresh session reflecting the newest state; a bare `after` cursor (no session) or `"live": true` preserves the original fully-live keyset behavior.

Continuation failures are explicit machine-readable codes:

- `ledger_filter_mismatch`: the continuation changes `lane`, `channel`, `state`, or `within_ms` relative to the opening filter. Page `limit` and cursor position may differ.
- `ledger_observation_expired`: the handle was released with `ledger_close`, evicted by the bounded LRU retention set, or aged out. The caller must open a new view.
- `ledger_cursor_invalid`: the cursor key is not a row of that frozen observation.

Retention is finite: at most 32 concurrent observations, LRU-evicted oldest first, with a 15 minute TTL. Each observation stores only the active-job set (admission caps active jobs at 8192) as value copies; page reads do not take the scheduler lock, so retention bookkeeping never blocks dispatch. `ledger_views` reports the current count and budget. The `timerwicket ledger` command walks one stable session by default and prints the session descriptor together with the aggregated summary; `-live` restores the legacy drifting cursor walk.
