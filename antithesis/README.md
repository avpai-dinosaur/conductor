# Antithesis workloads

## `conductor/`: two Conductor servers on one Postgres

**What it tests.** Two Conductor servers (built from this checkout) share one Postgres, which holds
the execution store, the task and decider queues, the index and the workflow execution lock
(`conductor.workflow-execution-lock.type=postgres`). Antithesis kills, pauses and partitions all
three containers while the driver runs workflows through them. The server config is
`conductor/server/conductor.properties`. Postgres runs with TCP keepalives (10 s idle, 3 probes 5 s
apart), `tcp_user_timeout=30000` and `idle_in_transaction_session_timeout=60s`, so that a server killed mid-transaction
doesn't hold row locks for the OS default of ~2 h (see `ISSUES.md`), and the servers' JDBC URL sets
`connectTimeout`, `loginTimeout` and `socketTimeout`, since pgjdbc has none by default and a login to
a restarted Postgres's old address otherwise hangs for 15+ minutes. The server entrypoint (bash) restarts
the JVM only after a status-1 exit, which is how it fails to start (for example, Postgres was
down); any other exit, such as a crash, is final and reported.

**The driver** (`conductor/driver/`, Java, [hegel](https://hegel.dev)) is both the Conductor client
and its workers, over the REST API, against a server drawn per request. It registers two worker
task types (`aw_a`, `aw_b`, 10 s response timeout, 2 retries) and five workflows that cover the
main system tasks: `aw_linear` (SIMPLE, INLINE, SIMPLE), `aw_fork` (FORK_JOIN/JOIN), `aw_loop`
(DO_WHILE), `aw_sub` (SUB_WORKFLOW of `aw_linear`) and `aw_wait` (WAIT, signalled). Its rules start
workflows, poll (single and batch), update tasks (COMPLETED, FAILED, IN_PROGRESS with callback,
FAILED_WITH_TERMINAL_ERROR, abandon; `/tasks` and `/tasks/update-v2`; sometimes sent twice),
signal waits, terminate, pause and resume, retry, restart and rerun (only on workflows marked
reopenable at start), force decides, requeue sweeps, and read workflows. Every completed task
outputs a unique value, so each output can be traced to the update that sent it.

**Properties** (driver assertions; each is checked on every read):

| Property | Checks |
| --- | --- |
| an acknowledged workflow is never lost | a workflow whose start returned 200 never reads as 404 |
| a finished workflow's status never changes | once seen terminal, a later read shows the same status (not reopened) |
| terminating a completed workflow is refused | `DELETE /workflow/{id}` never succeeds after the workflow was seen COMPLETED |
| a terminated workflow stays terminated | after an acknowledged terminate |
| a paused workflow stays paused until resumed | after an acknowledged pause, with no resume that could land after it |
| a workflow never schedules the same task twice | no two tasks share (reference name, retry count) |
| an acknowledged task completion is never undone | after a 2xx COMPLETED update, the task is terminal |
| a completed task stays completed | once seen COMPLETED, the task keeps that status and output |
| a completed task carries an output its worker sent for it | its value was sent for that task |
| a task is scheduled only after the task before it completes | per workflow definition |
| a join completes only after every branch completes | |
| a completed workflow's output matches its completed tasks | per workflow definition |
| every task of a finished workflow is finished | no SCHEDULED or IN_PROGRESS task in a terminal workflow |
| a polled task is handed out in progress | |

**Property variants.** Known issues (`ISSUES.md`) break several of these for workflows the driver
retried or restarted, or that it (or a parent's or child's) terminate touched. Those workflows
report under the same property name with ", after a retry or restart" (any retry, restart or
rerun) or ", after a terminate" appended; tasks left open in workflows the decider ended report with ", after it failed or timed
out"; a completed task later read as TIMED_OUT, and a JOIN completed over a branch with a timed-out
attempt, report with ", after a response timeout"; and workflows still unfinished after the eventually's drain report with ", with no tasks
scheduled", ", with a JOIN whose branches all completed", ", with every task finished" or
", after a retry or restart" when they match those known causes. The
main properties stay free to catch other causes. The driver sends at most one retry, restart or
rerun at a time per workflow (concurrent retries are a known issue).

The **eventually** (a rare rule) stops faults, waits for both servers, then works every remaining
task, signals waits and resumes paused workflows, and asserts: *the servers serve requests again
once faults stop*, *every workflow finishes once faults stop*, *every task of a finished workflow
is finished once faults stop*, *every sub-workflow belongs to a sub-workflow task of its
parent*, and *the search index agrees with the store once faults stop* (status of every finished
workflow, via `GET /api/workflow/search`). Then it exits, ending the timeline.

**SUT assertions.** A separate commit adds the Antithesis Java SDK to `conductor-core` and
`conductor-postgres-persistence` and `Assert.reachable` calls on branches that only faults or races
reach (lock contention in decide and terminate, task updates that lose a race, polls of tasks
that finished, the unack sweep, sweeper repairs, sub-workflow relaunch). Outside Antithesis they
do nothing unless `ANTITHESIS_SDK_LOCAL_OUTPUT` is set.

**Instrumentation.** The server image explodes the Spring Boot jar and runs from a flat classpath.
`conductor-core`, `conductor-common`, `conductor-common-persistence`,
`conductor-postgres-persistence`, `conductor-rest` and the server jar are in
`/opt/antithesis/catalog` (instrumented); third-party jars are not. The driver's jars are
instrumented too.

**Patterns.** None: the driver speaks REST itself, and Conductor's own client keeps nothing between
requests that the workload needs to exercise.

### Run it

```sh
conductor/scripts/build.sh                 # build both images
conductor/scripts/local-run.sh 300         # local loop: 5 minutes, eventually off
conductor/scripts/local-run.sh 400 120     # local loop: eventually after 2 minutes
conductor/scripts/launch.sh 12 "smoke"     # validate and launch (compute hours, description)
```

`local-run.sh` adds `local/docker-compose.coverage.yaml` (JaCoCo on both servers, local SDK output)
and writes logs, `sdk-*.jsonl` and `jacoco-*.exec` to `/tmp/conductor-antithesis-local/<time>/`.
Launches use `--fault-tolerance high_availability --fault-exclusions '^driver$'`.

### Findings

See `ISSUES.md`. Standalone reproducers for the issues that have one are in `conductor/repro/`
(`conductor/repro/run.sh <script>` runs one against a single local server, no faults).
