# Reproducers

Standalone reproducers for the issues in [`../../ISSUES.md`](../../ISSUES.md). Each one runs against
a single Conductor server on Postgres with no faults injected, and exits non-zero when it
reproduces the bug. `run.sh` starts that server (the workload's image, built from this checkout)
and runs one script:

```sh
./run.sh terminate_race.py 150
```

| Script | Issue | Result when the issue was written |
| --- | --- | --- |
| `terminate_race.py [ATTEMPTS]` | Terminate acts on a snapshot read before the workflow lock | 97/150 terminated workflows kept a pollable task |
| `retry_race.py [ATTEMPTS]` | Concurrent retries schedule the same task twice | 19 of the 20 retry+retry pairs (the script also tries retry+restart on odd attempts) |
| `polldata_lock.sh` | A server dying mid-transaction blocks every poll of a task type | polls hang; unrelated requests fail once the pool is used up |
| `timeout_race.py [ATTEMPTS]` | A decide that ends a workflow drops its in-memory task timeouts | 3/5 workflows ended TIMED_OUT with a task IN_PROGRESS |
| `restart_gap.py [ATTEMPTS]` | Restart deletes then re-creates the workflow | 29/30 restarts made concurrent reads return 404 |
| `restart_loss.sh` | Same issue: a server dying mid-restart loses the workflow | the workflow is gone for good (404, no row) |
| `rerun_bugs.py` | Rerun from a FORK_JOIN task; rerun re-dispatches superseded attempts | both reproduce (cases A and B) |

The races are timing-dependent: a run may need more attempts on a faster or slower machine.
`restart_loss.sh` kills and restarts the `conductor1` container.
