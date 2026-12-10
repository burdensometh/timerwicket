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
| `deadline_ledger` | Active jobs ordered by deadline. Supports channel, lane, state, horizon, and an optional live page cursor. |
| `events`, `watch_events` | Bounded event pages with an `after` cursor, optional filters, and optional `wait_ms` for watch. |
| `sample`, `samples`, `compare_samples` | Live Linux process data, retained observations, and exact counter deltas using sequence endpoints. |
| `latencies`, `connections` | Fixed bucket elapsed-time distributions and current connection pressure. |
| `arm_gate`, `release_gate`, `forget_gate`, `gates` | Named controlled pauses with `hold_ms` on arm. Awaiting work continues on release or loses its authorization if canceled. |
| `reserve`, `withdraw_reservation`, `reservations` | Hold worker slots in a channel's current lane for that channel's queued work, release a reservation online, or list active reservations. Fenced by `expected_generation`. |

### Slot reservations

When a lane is shrunk or rerouted, an operator can reserve the next worker slots that become free in one target channel's current lane. A reservation takes `channel`, a positive `slots` count, a `reason`, and the `expected_generation`; it binds to the lane that currently routes that channel. Reserved slots are drawn from the lane's existing worker limit, so they never add capacity and the total in-flight count cannot exceed the global or per-lane limits. At least one worker per lane must stay unreserved so other channels cannot be starved.

While a reservation is outstanding, its target channel's eligible queued requests claim the reserved slots first, in queue order and subject to their own deadlines; other channels routed through the same lane continue to use the unreserved remainder. An attempt that already started keeps running on, and settles against, the lane where it began — reservations only steer launches that have not happened yet. A slot stays accounted against its reservation until the occupying attempt physically completes, including when that attempt later retries.

`withdraw_reservation` takes effect immediately: outstanding promises disappear, while jobs already launched through the reservation run to completion on their original lane. Both reservations and policy changes are fenced by the same generation counter, so a delayed adjustment carrying a stale `expected_generation` is rejected with `conflict` and can never reclaim a slot a newer revision already decided. An `apply` or `rollback` that reroutes a channel automatically revokes reservations whose lane no longer matches the new route; rollback still emits a fresh revision. The same long-lived data connections keep submitting and waiting throughout. Reservation lifecycle events (`reservation_held`, `reservation_consumed`, `reservation_withdrawn`, `reservation_revoked`, `reservation_settled`) appear in the event stream, and the deadline ledger marks each entry's `reservation_id` and a `reserved` capacity reason.

```sh
/tmp/timerwicket call -socket "$run/control" -op apply \
  -json '{"expected_generation":1,"reason":"priority test","routes":{"background":"high"}}'
/tmp/timerwicket capture -socket "$run/control" -duration 3s
/tmp/timerwicket exercise -socket "$run/data" -clients 2 -jobs 30 -window 3
```

The observation ring can report an overwritten cursor. A ledger page is a live view. A capture window returns both process sample endpoints and any event retention gap. Linux kernel counts and timing are separate from application observations and display timestamps.
