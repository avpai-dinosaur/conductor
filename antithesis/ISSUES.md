# Findings from the Antithesis workload

Issues found by the `conductor/` workload, written in GitHub issue format and ready to file.
Each is one root cause. Trackers searched for duplicates: `conductor-oss/conductor` on GitHub
(open and closed). The git origin's own tracker (`avpai-dinosaur/conductor` on
github.int.exe.xyz) could not be searched from this machine, so status there is **unchecked**.

Runs referenced below are on the `orbitinghail` tenant. Source line numbers refer to the base commit
`40f8cb976` (the `antithesis-workload` branch adds assertion lines, so its numbers are a few higher).

The reproducers are also committed in `conductor/repro/` (see its README; `run.sh` starts a single
server and runs one).

| # | Issue | Upstream status | Standalone reproducer |
| --- | --- | --- | --- |
| 1 | Terminate acts on a snapshot read before the workflow lock | Related: #291 (open) covers one consequence | Yes (97/150, no faults) |
| 2 | Terminating a parent relaunches its sub-workflow under a random id | New | No |
| 3 | Concurrent retries schedule the same task twice | New | Yes (19/20, no faults) |
| 4 | A server dying mid-transaction blocks every poll cluster-wide | New | Yes |
| 5 | A decide that ends a workflow drops its in-memory task timeouts | New | Yes (3/5, no faults) |
| 6 | A JOIN whose postpone fails is hidden for an hour | Fix proposed in PR #1857 (open) | No |
| 7 | Restart deletes then re-creates the workflow (404s; can lose it) | New | Yes (29/30; and a loss demo) |
| 8 | A failed terminate leaves the workflow RUNNING, never evaluated | New (same end state as #1839) | No |
| 9 | Sub-workflow start can lose its only decider-queue entry | New | No |
| 10 | Overlapping decides (lease expiry) schedule duplicate tasks | Related: #1835 / PR #1836 | No |
| 11 | Search index left RUNNING when the last index write fails | Possibly the cause of #471 (open) | No |
| 12 | Rerun from a FORK_JOIN task leaves the FORK SCHEDULED forever | New | Yes (no faults) |
| 13 | Rerun re-dispatches superseded attempts of earlier tasks | New | Yes (no faults) |
| 14 | A decide's response timeout overwrites a worker's COMPLETED | New | No |

Upstream conductor-oss/conductor#1839 (workflow left RUNNING with no decider-queue entry when a
start fails between its writes) was also hit in every run; it is not repeated here.

---

# Terminating a workflow acts on a snapshot read before the workflow lock: tasks scheduled meanwhile are left running, and completed tasks are overwritten as CANCELED

every task of a finished workflow is finished

`WorkflowExecutorOps.terminateWorkflow(String workflowId, String reason)` reads the workflow and
its tasks **without the workflow execution lock** (`WorkflowExecutorOps.java:809`), checks the status
on that copy, then calls `terminateWorkflow(WorkflowModel, ...)`, which takes the lock
(`:842`) but never re-reads the workflow. Everything after that works from the stale copy:

* `cancelNonTerminalTasks` (`:2009`) cancels only the tasks in the copy, and saves each one with the
  unconditional `executionDAOFacade.updateTask(task)` (`:2040`). A task that a decide scheduled
  after the read is not in the copy: it stays `SCHEDULED`, stays in its task queue, and is handed to
  the next worker that polls, although its workflow is `TERMINATED`. The worker's completion is
  then ignored ("Workflow ... has already finished execution. Task update ... ignored"), so the
  task stays `IN_PROGRESS` forever.
* A task that was `IN_PROGRESS` in the copy but that its worker has since completed is written back
  as `CANCELED`, overwriting the `COMPLETED` status and output that the worker's update stored
  (and that `updateTask`'s conditional write, `updateTaskIfNotTerminal`, exists to protect).
* The status checks (`COMPLETED`/`TERMINATED`/terminal) run on the stale copy, so concurrent
  terminates of the same workflow each pass and each cancel from their own copy, and a terminate
  can relabel a workflow a decide completed after the read.
* The same pattern is in `SubWorkflow.terminateSubWorkflow`, which reads the child with
  `getWorkflow(workflowId, true)` and passes that copy to `terminateWorkflow(WorkflowModel, ...)`
  when a parent is terminated.

The lock taken at `:842` only serializes the stale write with the decide; it does not make the
write correct. Its result is also ignored, and the `finally` block calls `deleteLock` (`:974`),
which deletes the lock row even when this thread never acquired it.

A representative occurrence from the run: the driver terminated an `aw_wait` workflow (WAIT `w`,
then SIMPLE `t5`) while the decide that followed signalling `w` was scheduling `t5`. The workflow
ended `TERMINATED` with `t5` still `SCHEDULED`; the next read reported
`{"status":"TERMINATED","open":["t5:SCHEDULED"]}`. In the same run, a `COMPLETED` fork branch
(`f3`, completed by a worker with output `{"v":7}`) later read back as `CANCELED` with empty output
after three concurrent terminates of its workflow each logged "is terminated because of driver".

Related: conductor-oss/conductor#291 (open) reports one consequence of the same stale read:
sub-workflows launched by a concurrent decide are left running. This report adds the two
consequences above, which do not need sub-workflows: orphaned tasks that are still dispatched to
workers, and acknowledged completions overwritten as `CANCELED`.

## Reproduction

Against any Conductor server (one server is enough; reproduced with Postgres persistence), this
script starts a two-task workflow, takes `t1` as a worker, then completes `t1` and terminates the
workflow concurrently. In one local run, 97 of 150 attempts left a `TERMINATED` workflow with
`t2` `SCHEDULED`, and `GET /api/tasks/poll/repro_b` then handed that `t2` to a worker. Some
attempts also show `t1=CANCELED` together with `t2` scheduled, which means `t1` had completed
(the decide that scheduled `t2` saw it completed) and terminate then overwrote it.

```python
#!/usr/bin/env python3
# usage: terminate_race.py BASE_URL [ATTEMPTS]
import json, random, sys, threading, time, urllib.error, urllib.request

BASE = sys.argv[1].rstrip("/")
ATTEMPTS = int(sys.argv[2]) if len(sys.argv) > 2 else 200

def call(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(BASE + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()

def setup():
    call("POST", "/api/metadata/taskdefs", [
        {"name": n, "retryCount": 0, "timeoutSeconds": 300, "responseTimeoutSeconds": 60,
         "ownerEmail": "repro@example.com"} for n in ("repro_a", "repro_b")])
    status, text = call("PUT", "/api/metadata/workflow", [{
        "name": "repro_linear", "version": 1, "schemaVersion": 2, "ownerEmail": "repro@example.com",
        "tasks": [{"name": "repro_a", "taskReferenceName": "t1", "type": "SIMPLE"},
                  {"name": "repro_b", "taskReferenceName": "t2", "type": "SIMPLE"}]}])
    assert status // 100 == 2, text

def attempt():
    status, wf_id = call("POST", "/api/workflow/repro_linear?version=1", {})
    assert status == 200, wf_id
    for _ in range(50):  # take t1, as a worker would
        status, text = call("GET", "/api/tasks/poll/repro_a?workerid=repro")
        if status == 200 and text:
            t1 = json.loads(text)
            if t1["workflowInstanceId"] == wf_id:
                break
            call("POST", "/api/tasks", {"workflowInstanceId": t1["workflowInstanceId"],
                                        "taskId": t1["taskId"], "status": "COMPLETED"})
        time.sleep(0.02)
    else:
        raise RuntimeError("t1 never polled")
    results = {}
    def complete():
        results["update"] = call("POST", "/api/tasks", {
            "workflowInstanceId": wf_id, "taskId": t1["taskId"], "status": "COMPLETED",
            "outputData": {"v": 1}})
    def terminate():
        time.sleep(random.uniform(0, 0.03))
        results["terminate"] = call("DELETE", f"/api/workflow/{wf_id}?reason=repro")
    threads = [threading.Thread(target=complete), threading.Thread(target=terminate)]
    for t in threads: t.start()
    for t in threads: t.join()
    time.sleep(0.3)
    wf = json.loads(call("GET", f"/api/workflow/{wf_id}?includeTasks=true")[1])
    open_tasks = [(t["referenceTaskName"], t["status"]) for t in wf["tasks"]
                  if t["status"] in ("SCHEDULED", "IN_PROGRESS")]
    t1_now = next(t for t in wf["tasks"] if t["taskId"] == t1["taskId"])["status"]
    return wf_id, wf["status"], open_tasks, results, t1_now

setup()
orphaned = 0
for i in range(ATTEMPTS):
    wf_id, status, open_tasks, results, t1_now = attempt()
    if status == "TERMINATED" and open_tasks:
        orphaned += 1
        print(f"attempt {i}: workflow {wf_id} is TERMINATED but has unfinished tasks {open_tasks};"
              f" t1={t1_now}; update={results['update'][0]} terminate={results['terminate'][0]}")
        code, text = call("GET", "/api/tasks/poll/repro_b?workerid=repro")
        if code == 200 and text:
            t = json.loads(text)
            print(f"  poll repro_b handed out task {t['taskId']} of workflow {t['workflowInstanceId']}")
print(f"{orphaned}/{ATTEMPTS} terminated workflows kept unfinished tasks")
sys.exit(1 if orphaned else 0)
```

Output excerpt:

```text
attempt 137: workflow 17b9d777-c52a-48c5-83ec-05068397f56b is TERMINATED but has unfinished tasks [('t2', 'SCHEDULED')]; t1=CANCELED; update=200 terminate=200
  poll repro_b handed out task d2b9feaa-98ae-4f25-9239-fe4c2cebad3a of workflow 17b9d777-c52a-48c5-83ec-05068397f56b (status IN_PROGRESS)
...
97/150 terminated workflows kept unfinished tasks
```

## Details

* Antithesis run: [`938500f242c5db1a2759c01071d0eb03-68-1`](https://orbitinghail.antithesis.com/run?run_id=938500f242c5db1a2759c01071d0eb03-68-1)
* Input hash: `7835955705868191768`
* vtime: `22.57248703483492`
* Version: `40f8cb976` (with the Antithesis assertions of `26ebc1ac3`)

<details><summary>Other properties and moments with this cause</summary>
<p>

* `every task of a finished workflow is finished`: 36 failing examples; e.g. hash `243182536971828132` vtime `29.726`: child `aw_linear` `b1ca6e4f-...` `TERMINATED` (cascade from its parent) with `t1` `IN_PROGRESS`.
* `an acknowledged task completion is never undone`: 15 failing examples; same moment: the worker's `COMPLETED` update of that `t1` returned 200 but was ignored because the workflow had ended.
* `a completed task stays completed`: 3 failing examples; hash `-4393408782255607822` vtime `120.552`: fork branch `f3` read `COMPLETED` (`v=7`), later `CANCELED` with no output.
* `every task of a finished workflow is finished once faults stop`: 7 failing examples.
* The same cancel ran with no injected faults before it (first fault at vtime 56.66 in hash `6075368376494441667`), so faults are not needed; the race is between concurrent requests.

</p>
</details>

---

# Terminating a parent can relaunch its sub-workflow under a random id, which then runs to completion with no parent

every sub-workflow belongs to a sub-workflow task of its parent

When a parent workflow is terminated while its `SUB_WORKFLOW` task has launched a child but the
attach (`subWorkflowId`) is not yet saved, the parent's terminate starts a **new** child that
nothing owns:

1. `cancelNonTerminalTasks` calls `SubWorkflow.cancel` (`WorkflowExecutorOps.java:2009`ff.) before it
   saves the task as `CANCELED`. `cancel` finds no `subWorkflowId` and terminates the deterministic
   child (`SubWorkflow.java`, `cancel` → `terminateSubWorkflow`).
2. Terminating the child calls `updateParentWorkflowTask` (`WorkflowExecutorOps.java:3210`), which
   re-reads the parent's task from the store (still `SCHEDULED`, no `subWorkflowId`) and runs
   `SubWorkflow.execute` on it.
3. `execute`'s SCHEDULED-recovery (`SubWorkflow.java:253-267`) treats this as a crashed launch and
   calls `start()` again. The deterministic child id now names a `TERMINATED` workflow, so the
   collision path (`SubWorkflow.java:213-222`) starts a fresh child with a random id from
   `idGenerator.generate()`.
4. The parent's terminate then finishes and saves the parent `TERMINATED`. The new child keeps
   running. Its random id is unreachable from `cancel`'s deterministic-id fallback, so no later
   terminate of the parent reaches it; it runs its tasks (handing them to workers) to the end.

The recovery's comment says it is "safe in any caller context", but here it runs inside the
parent's own termination, and nothing in `start()` checks that the parent is still running.

Representative occurrence, all in one `DELETE /api/workflow/2a0b1440-...` request on `conductor1`
(`http-nio-8080-exec-9`), with the launcher on `system-task-worker-8`:

```text
86.7663 [system-task-worker-8] Pushed workflow f954d341-... to _deciderQueue for expedited evaluation
86.7673 [exec-9] Checking deterministic child workflow f954d341-... for unattached sub-workflow task 8c62c79a-... in parent workflow 2a0b1440-... during cancel
86.7673 [system-task-worker-8] Attached sub-workflow task 8c62c79a-... to child workflow f954d341-... with status RUNNING
86.7684 [exec-9] Workflow f954d341-... is terminated because of Parent workflow has been terminated with reason: driver
86.7684 [exec-9] Retrying sub-workflow launch for task 8c62c79a-... in parent workflow 2a0b1440-... because it is scheduled without an attached child workflow id
86.7880 [exec-9] Pushed workflow 9deb3944-... to _deciderQueue for expedited evaluation
86.7885 [exec-9] Attached sub-workflow task 8c62c79a-... to child workflow 9deb3944-... with status RUNNING
86.7921 [exec-9] Workflow 2a0b1440-... is terminated because of driver
95.6271 [conductor2] aw_linear.1/9deb3944-... updated parent 2a0b1440-... task 8c62c79a-...   (child COMPLETED)
```

Possible fixes: save the task as `CANCELED` before calling `cancel()`; do not run the
SCHEDULED-recovery from `updateParentWorkflowTask`; and have `start()` check, after creating the
child, that the parent is still running and terminate the child otherwise.

Related but different: conductor-oss/conductor#291 (terminate reads a stale snapshot, so children
launched by a concurrent decide are left running). Here the child is started by the terminate
itself.

## Details

* Antithesis run: [`938500f242c5db1a2759c01071d0eb03-68-1`](https://orbitinghail.antithesis.com/run?run_id=938500f242c5db1a2759c01071d0eb03-68-1)
* Input hash: `1345301593256272643`
* vtime: `198.23` (the eventually's check; the events above are at vtime 86.77-95.63)
* Version: `40f8cb976` (with the Antithesis assertions of `26ebc1ac3`)

<details><summary>Other moments</summary>
<p>

* The same property also fails (11 of 61 checks in this run) when terminate's stale task copy overwrites the attach, leaving the parent's `SUB_WORKFLOW` task `CANCELED` with `subWorkflowId=null` while its child exists (e.g. hash `6075368376494441667` vtime `60.437`, parent `eae7c8b8-...`, child `b1ca6e4f-...`, with no faults before vtime 56.66). That variant is the stale-snapshot terminate issue above.

</p>
</details>

---

# Concurrent retries of a failed workflow schedule the same task twice

a workflow never schedules the same task twice

`WorkflowExecutorOps.retry(String, boolean)` (`WorkflowExecutorOps.java:298`) and `restart`
(`:207`) take no workflow execution lock. Each reads the workflow, checks that it is terminal,
and rewrites it from its own copy. When two `POST /api/workflow/{id}/retry` requests for the same
failed workflow overlap (two operators, a client retrying a timed-out call, two servers behind a
load balancer), both pass the check, and each `retryFailedTasks` adds its own copy of the failed
task with the same `referenceTaskName` and `retryCount + 1`. `dedupAndAddTasks` (`:2060`) only
de-duplicates against the request's own in-memory copy, and `updateTasks(workflow.getTasks())`
(`:571`) stores the copies through `PostgresExecutionDAO.updateTask`, which bypasses the
`task_scheduled` uniqueness that `createTasks` enforces. Both copies are queued, so **two workers
execute the same step**. Both requests return 204.

A retry overlapping a `restart` does worse: `restart` deletes the tasks (`resetWorkflow`, `:259`),
and the retry's `updateTasks(workflow.getTasks())` writes its stale pre-restart rows back, so the
restarted workflow has two `#0` attempts of its first task. In the run, such a workflow completed
with the wrong output: `aw_linear` completed with `{"a":174,"b":180,"i":null}`, because the
INLINE task `inl` resolved `${t1.output.v}` against the attempt that had not completed.

## Reproduction

Against one Conductor server, make a one-task workflow fail, then send two retries at once.
19 of 20 retry pairs left the workflow `RUNNING` with two `SCHEDULED` copies of `t1` at
`retryCount` 1:

```python
#!/usr/bin/env python3
# usage: retry_race.py BASE_URL [ATTEMPTS]
import json, sys, threading, time, urllib.error, urllib.request

BASE = sys.argv[1].rstrip("/")
ATTEMPTS = int(sys.argv[2]) if len(sys.argv) > 2 else 20

def call(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(BASE + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()

call("POST", "/api/metadata/taskdefs", [{"name": "retry_a", "retryCount": 0, "timeoutSeconds": 300,
     "responseTimeoutSeconds": 60, "ownerEmail": "repro@example.com"}])
call("PUT", "/api/metadata/workflow", [{"name": "retry_wf", "version": 1, "schemaVersion": 2,
     "ownerEmail": "repro@example.com", "restartable": True,
     "tasks": [{"name": "retry_a", "taskReferenceName": "t1", "type": "SIMPLE"}]}])

def failed_workflow():
    wf_id = call("POST", "/api/workflow/retry_wf?version=1", {})[1]
    while True:  # fail t1, as a worker would
        status, text = call("GET", "/api/tasks/poll/retry_a?workerid=repro")
        if status == 200 and text:
            t = json.loads(text)
            call("POST", "/api/tasks", {"workflowInstanceId": t["workflowInstanceId"], "taskId": t["taskId"],
                                        "status": "FAILED_WITH_TERMINAL_ERROR"})
            if t["workflowInstanceId"] == wf_id:
                break
        time.sleep(0.02)
    while json.loads(call("GET", f"/api/workflow/{wf_id}")[1])["status"] != "FAILED":
        time.sleep(0.05)
    return wf_id

bad = 0
for i in range(ATTEMPTS):
    wf_id = failed_workflow()
    codes = []
    threads = [threading.Thread(target=lambda: codes.append(call("POST", f"/api/workflow/{wf_id}/retry")[0]))
               for _ in range(2)]
    for t in threads: t.start()
    for t in threads: t.join()
    time.sleep(0.3)
    wf = json.loads(call("GET", f"/api/workflow/{wf_id}?includeTasks=true")[1])
    keys = [(t["referenceTaskName"], t["retryCount"]) for t in wf["tasks"]]
    dups = sorted({k for k in keys if keys.count(k) > 1})
    if dups:
        bad += 1
        live = [(t["referenceTaskName"], t["retryCount"], t["status"]) for t in wf["tasks"]
                if t["status"] in ("SCHEDULED", "IN_PROGRESS")]
        print(f"attempt {i} (retry codes {codes}): workflow {wf_id} {wf['status']} duplicates={dups} unfinished={live}")
print(f"{bad}/{ATTEMPTS} workflows got the same task scheduled more than once")
sys.exit(1 if bad else 0)
```

```text
attempt 10 (retry codes [204, 204]): workflow 18c1890a-2cce-4e8d-94c6-db2a07237c78 RUNNING duplicates=[('t1', 1)] unfinished=[('t1', 1, 'SCHEDULED'), ('t1', 1, 'SCHEDULED')]
...
19/20 workflows got the same task scheduled more than once
```

## Details

* Antithesis run: [`938500f242c5db1a2759c01071d0eb03-68-1`](https://orbitinghail.antithesis.com/run?run_id=938500f242c5db1a2759c01071d0eb03-68-1)
* Input hash: `5451699431372218394`
* vtime: `26.357607631245628`
* Version: `40f8cb976` (with the Antithesis assertions of `26ebc1ac3`)

<details><summary>Evidence</summary>
<p>

* Representative: at vtime 26.0378, `conductor1` threads `exec-4` and `exec-7` both logged "Workflow aw_sub.1/8f35b264-... was retried" in the same millisecond; at 26.126 two async workers attached two different `sub` tasks (`5661353f`, `c7ba9b0c`) to two different children; at 26.358 the read showed `sub#1` twice.
* 8 of the 15 failing checks of this property in the run have a logged pair of concurrent retries (e.g. workflows `619f716a` at 44.452/44.454 on conductor1/conductor2, `05ba97c6` at 39.620/39.622). 6 more match a restart overlapping a retry (restart logs nothing, so this pairing is inferred from the duplicated `#0` attempts).
* Wrong output: hash `-7486404948491661519` vtime `53.093` (`a completed workflow's output matches its completed tasks`), workflow `f54b9dbd-...`.
* Related but different: conductor-oss/conductor#1892 (a single retry stores RUNNING before its task changes, racing a decide).
* `rerunWF` takes no lock either: it saves the workflow `RUNNING` before it resets the rerun task and removes the tasks after it, so a decide in between can complete the workflow again with its old output before the rerun's changes land (seen in soak run `bac5f438ed9b88ba524e36987f73a423-69-0`, hash `2491782291544985955` vtime `40.83`: `aw_wait` `536f543f-...` read `COMPLETED` with `w` `IN_PROGRESS` and `t5` gone).

</p>
</details>

---

# A server that dies mid-transaction blocks every poll of a task type on every server, until Postgres drops its connection

every workflow finishes once faults stop

Every poll updates the task type's `poll_data` row synchronously, in its own transaction
(`ExecutionService.poll` → `ExecutionDAOFacade.updateTaskLastPoll` → `PostgresPollDataDAO.updateLastPollData`,
`UPDATE poll_data ... WHERE queue_name=? AND domain=?`; `conductor.postgres.pollDataFlushInterval`
defaults to 0, i.e. write-through). If a server dies between that `UPDATE` and its `COMMIT` without
its TCP connection being closed (host crash, VM loss, or a kill while partitioned from Postgres),
Postgres keeps the backend "idle in transaction" holding the row lock until TCP keepalive notices,
by default after about two hours. Until then:

* every poll of that task type, on every server, blocks on the row lock (no `lock_timeout`, no
  statement timeout);
* each blocked poll pins a Hikari connection, so once a server's pool (10 by default) is used up,
  all of its database work fails: other polls, task updates, the sweeper, the unack sweep, reads.

So one dead server takes every surviving server down with it. The same applies to the other
statements a dead server can leave open (the run also showed queue-pop and `createTasks`
transactions left idle in transaction), but the `poll_data` write is the one every worker hits.

The bookkeeping write that does this is not needed to hand out a task. Mitigations: make it
asynchronous by default (`pollDataFlushInterval`), or best-effort with a short `lock_timeout`
(`SET LOCAL lock_timeout`), and document `idle_in_transaction_session_timeout` and
`tcp_keepalives_*` for Postgres deployments.

## Reproduction

With a Conductor server on Postgres, hold the `poll_data` row in an open transaction (what the
dead server leaves behind) and poll:

```bash
#!/bin/bash
# Needs containers `conductor1` (Conductor on Postgres, with curl) and `postgres` (user/db conductor).
C="docker exec conductor1 curl -s -o /dev/null -w %{http_code}"
docker exec conductor1 curl -s -X POST -H 'Content-Type: application/json' localhost:8080/api/metadata/taskdefs \
  -d '[{"name":"lock_a","timeoutSeconds":300,"responseTimeoutSeconds":60,"ownerEmail":"repro@example.com"}]'
echo "first poll (creates the poll_data row): $($C 'localhost:8080/api/tasks/poll/lock_a?workerid=w')"
docker exec -d postgres psql -U conductor -d conductor -c \
  "BEGIN; UPDATE poll_data SET modified_on = now() WHERE queue_name = 'lock_a'; SELECT pg_sleep(600);"
sleep 2
echo "poll with a 10s client timeout: $($C --max-time 10 'localhost:8080/api/tasks/poll/lock_a?workerid=w') (000 = no answer)"
for i in $(seq 1 12); do $C --max-time 60 'localhost:8080/api/tasks/poll/lock_a?workerid=w' >/dev/null & done
sleep 8
echo "GET /api/workflow/running/x: $($C --max-time 20 localhost:8080/api/workflow/running/x)"
docker exec postgres psql -U conductor -d conductor -tAc \
  "select count(*) from pg_stat_activity where wait_event_type = 'Lock' and query like 'UPDATE poll_data%'"
```

```text
first poll (creates the poll_data row): 204
poll with a 10s client timeout: 000 (000 = no answer)
GET /api/workflow/running/x: 500
10
```

(The server here had `spring.datasource.hikari.connection-timeout=5000`; with the default 30 s the
unrelated request fails after 30 s instead.)

## Details

* Antithesis run: [`938500f242c5db1a2759c01071d0eb03-68-1`](https://orbitinghail.antithesis.com/run?run_id=938500f242c5db1a2759c01071d0eb03-68-1)
* Input hash: `-5939519278761942717`
* vtime: `294.15896968753077`
* Version: `40f8cb976` (with the Antithesis assertions of `26ebc1ac3`)

<details><summary>Evidence</summary>
<p>

* conductor2 was partitioned from Postgres at vtime 37.75 and killed at 39.10. At the failure moment `pg_stat_activity` still showed all 10 of the old conductor2's backends (10.89.0.4), 8 of them "idle in transaction"; pid 96 held an uncommitted `UPDATE poll_data`. The restarted servers' polls were queued behind it (`pid 109 blocked_by {96}`, then 19 more behind 109).
* Both restarted servers' pools were exhausted by vtime ~124 and ~134; from then on every database call timed out, including the sweeper and every read of the stuck workflow `f50582e3-...` (an `aw_loop` whose first decide's transaction was also left open by the dead server). After faults stopped, the workflow stayed `RUNNING` with no tasks for the whole 4-minute drain.
* The same dead-connection effect blocks server startup: Conductor runs Flyway with a session-level advisory lock (`flyway.postgresql.transactional.lock=false`, `PostgresConfiguration.java:85`, needed for `CREATE INDEX CONCURRENTLY`). In soak run `bac5f438ed9b88ba524e36987f73a423-69-0` (hash `8894064642189484969`, vtime 583.45), conductor2 was killed during startup at vtime 252.56 while holding that lock; Postgres kept the dead connection (unacknowledged data, so TCP keepalive did not apply) and both servers failed every startup for over 5 minutes with "Number of retries exceeded while attempting to acquire PostgreSQL advisory lock". Postgres `tcp_user_timeout` bounds this.
* Other failures of this property in the run are conductor-oss/conductor#1839 (workflow left `RUNNING` with no tasks when a start fails between its writes), e.g. hash `1405573213749186913` vtime `350.97`.

</p>
</details>

---

# A decide that ends a workflow drops the task timeouts it applied in the same pass: the workflow is TIMED_OUT or FAILED with a task still IN_PROGRESS

every task of a finished workflow is finished

`DeciderService.decide` marks timed-out tasks in memory (`timeoutTask`, `DeciderService.java:219`;
the task goes to `outcome.tasksToBeUpdated`, `:236`) and keeps evaluating the remaining pending
tasks. If a later task in the same pass has no retries left, `retry` throws
`TerminateWorkflowException` (`:561`). `decideOnce` catches it (`WorkflowExecutorOps.java:1923`)
and calls `terminate(workflow, twe)` (`:2794`), which saves only `twe.getTask()` (`:2816`) before
`terminateWorkflow`. `outcome.tasksToBeUpdated` is never saved (that happens only on the normal
path, `:1872`), and `cancelNonTerminalTasks` skips the first task because it is already terminal
**in memory**. So the stored task stays `IN_PROGRESS` in a workflow that is `TIMED_OUT` (or
`FAILED`), forever. Its worker's later completion is acknowledged with 200 and ignored
("Workflow ... has already finished execution").

The same partial save happens when a decide throws after scheduling a retry (e.g. `scheduleTask`
or `updateTasks` fails on a transient database error): the older attempt keeps `retried=false`
and `IN_PROGRESS`, and the next decide repeats the timeout in memory before ending the workflow.

No faults are needed: two branches of a fork that time out in the same decide, the first with a
retry left and the second without, are enough.

## Reproduction

```python
#!/usr/bin/env python3
# usage: timeout_race.py BASE_URL [ATTEMPTS]
import json, sys, time, urllib.error, urllib.request

BASE = sys.argv[1].rstrip("/")
ATTEMPTS = int(sys.argv[2]) if len(sys.argv) > 2 else 5

def call(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(BASE + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()

# Branch a may retry once, branch b may not; both time out 2 s after a worker takes them.
call("POST", "/api/metadata/taskdefs", [
    {"name": "to_a", "retryCount": 1, "retryDelaySeconds": 0, "timeoutSeconds": 60,
     "responseTimeoutSeconds": 2, "timeoutPolicy": "RETRY", "ownerEmail": "repro@example.com"},
    {"name": "to_b", "retryCount": 0, "timeoutSeconds": 60,
     "responseTimeoutSeconds": 2, "timeoutPolicy": "RETRY", "ownerEmail": "repro@example.com"}])
call("PUT", "/api/metadata/workflow", [{
    "name": "to_fork", "version": 1, "schemaVersion": 2, "ownerEmail": "repro@example.com",
    "tasks": [{"name": "fork", "taskReferenceName": "fork", "type": "FORK_JOIN",
               "forkTasks": [[{"name": "to_a", "taskReferenceName": "a", "type": "SIMPLE"}],
                             [{"name": "to_b", "taskReferenceName": "b", "type": "SIMPLE"}]]},
              {"name": "join", "taskReferenceName": "join", "type": "JOIN", "joinOn": ["a", "b"]}]}])

def take(task_type, wf_id):
    while True:
        status, text = call("GET", f"/api/tasks/poll/{task_type}?workerid=repro")
        if status == 200 and text and json.loads(text)["workflowInstanceId"] == wf_id:
            return
        time.sleep(0.05)

bad = 0
for i in range(ATTEMPTS):
    wf_id = call("POST", "/api/workflow/to_fork?version=1", {})[1]
    take("to_a", wf_id)   # a worker takes both branches and never answers
    take("to_b", wf_id)
    for _ in range(120):
        wf = json.loads(call("GET", f"/api/workflow/{wf_id}?includeTasks=true")[1])
        if wf["status"] != "RUNNING":
            break
        time.sleep(0.5)
    tasks = [(t["referenceTaskName"], t["retryCount"], t["status"]) for t in wf["tasks"]]
    print(f"attempt {i}: workflow {wf_id} {wf['status']} tasks={tasks}")
    bad += wf["status"] != "RUNNING" and any(t[2] in ("SCHEDULED", "IN_PROGRESS") for t in tasks)
print(f"{bad}/{ATTEMPTS} finished workflows kept unfinished tasks")
```

```text
attempt 0: workflow 02eae9de-... TIMED_OUT tasks=[('fork', 0, 'COMPLETED'), ('a', 0, 'TIMED_OUT'), ('b', 0, 'TIMED_OUT'), ('join', 0, 'CANCELED'), ('a', 1, 'CANCELED')]
attempt 1: workflow d9b7012c-... TIMED_OUT tasks=[('fork', 0, 'COMPLETED'), ('a', 0, 'IN_PROGRESS'), ('b', 0, 'TIMED_OUT'), ('join', 0, 'CANCELED')]
...
3/5 finished workflows kept unfinished tasks
```

(Attempt 0 is the other order: the two timeouts were handled in separate decides.)

## Details

* Antithesis run: [`b8a5f6efe2ce16181d566352ee24affb-69-0`](https://orbitinghail.antithesis.com/run?run_id=b8a5f6efe2ce16181d566352ee24affb-69-0)
* Input hash: `-2945283267126372025`
* vtime: `330.4675374291837`
* Version: `40f8cb976` (with the Antithesis assertions of `26ebc1ac3`)

<details><summary>Evidence</summary>
<p>

* Representative: `aw_fork` `0a574b2f-...`. At vtime 252.58 the conductor1 sweeper logged "Execution terminated of workflow ... TerminateWorkflowException: Task df76ec6f ... TIMED_OUT ... responseTimeout" from `DeciderService.decide`'s retry; in the same pass branch `f3` (`b34dda9a`, earlier by seq, retries left) had been timed out in memory. The workflow ended `TIMED_OUT` with `f3` `IN_PROGRESS`; at 308.13 the worker's `COMPLETED` for `b34dda9a` got 200 and was ignored. Properties failed at 330.47: `every task of a finished workflow is finished` and `an acknowledged task completion is never undone`.
* Partial-save variant: hash `-6692477749939064295` vtime `442.31` (`aw_linear` `15dc3c08-...`): a sweep's `updateTasks` failed on a Hikari timeout after queueing the retry `t1#2`, leaving `t1#1` `IN_PROGRESS`; the next decide ended the workflow `TIMED_OUT` with `t1#1` still open.
* The decider can also end the workflow `TERMINATED` this way (a `CANCELED` built-in task makes `retry` throw with status `TERMINATED` after the same pass timed other tasks out in memory): soak run `0136e9658e1666afdb77363ceddda99e-69-0`, hash `4542217769493109246`, vtime `524.044`, `aw_fork` `f64eda16-...` ended "terminated because of Task f0a53c4f failed with status: TERMINATED" with `f1` and `f3` still `IN_PROGRESS`.
* The partial save can also complete a workflow with the wrong output: in soak run `bac5f438ed9b88ba524e36987f73a423-69-0` (hash `1865903383710233436` vtime `134.18`, `aw_linear` `48136e03-...`), a sweep created `t1#1` but failed to save `t1#0` as timed out; the worker then completed `t1#0`, the decider moved on, and `inl` resolved `${t1.output.v}` against the latest attempt `t1#1` (no output yet), so the workflow completed with `"i": null`.
* A transient database error in `scheduleTask` also ends the workflow `FAILED` (hash `1866491176821412312` vtime `276.65`); conductor-oss/conductor#1857 (open) proposes retrying the decide instead, but not the missing save above.

</p>
</details>

---

# A JOIN whose postpone fails is hidden for an hour: its workflow stalls with every branch completed

every workflow finishes once faults stop

`AsyncSystemTaskExecutor.execute` reserves an in-progress JOIN's queue message for
`responseTimeoutSeconds + 1` seconds before evaluating it (`reserveInflightMessage`); a JOIN has
`responseTimeoutSeconds = 0`, so that is `TaskDef.ONE_HOUR + 1` = 3601 s. If the JOIN is not done,
it then calls `queueDAO.postpone`, which for Postgres is the default remove-then-push
(`QueueDAO.java:188`). When the `remove` throws (here: Hikari "Connection is not available" during
a network fault), the exception is only logged ("Error executing system task - JOIN, with id: ..."),
and the message stays reserved with `deliver_on = now + 3601 s`. Nothing brings it back sooner: the
unack sweep only looks at popped messages, the sweeper's repair skips the JOIN because
`containsMessage` is true, and a standard workflow's decide does not wake JOINs. So the workflow
stays `RUNNING`, with every branch `COMPLETED`, for an hour. A server dying between the reserve and
the postpone has the same effect.

Already addressed upstream by conductor-oss/conductor#1857 (open, not merged): "JOIN and
`PULL_WORKFLOW_MESSAGES` hold their queue message only briefly". Reported here with run evidence;
no separate upstream issue exists.

## Details

* Antithesis run: [`b8a5f6efe2ce16181d566352ee24affb-69-0`](https://orbitinghail.antithesis.com/run?run_id=b8a5f6efe2ce16181d566352ee24affb-69-0)
* Input hash: `7353653974649523189`
* vtime: `393.344`
* Version: `40f8cb976` (with the Antithesis assertions of `26ebc1ac3`)

<details><summary>Evidence</summary>
<p>

* `aw_fork` `719487ba-...`, JOIN `4b97267e-...` (tied to the workflow by conductor2's "Error updating task: 4b97267e-... in workflow: 719487ba-..." at vtime 72.62). At 116.39 conductor1 logged "Error executing system task - JOIN, with id: 4b97267e-..." with the stack `PostgresQueueDAO.remove:198 ← QueueDAO.postpone:188 ← AsyncSystemTaskExecutor.execute:246`, during a conductor1–postgres partition. No later line mentions the JOIN. Faults stopped at 145.3; sweeps at 170.9, 265.4 and 329.8 did not repair it; at 393.34 the workflow was `RUNNING` with `join#0=IN_PROGRESS` and `f1#1`, `f2#0`, `f3#1` `COMPLETED`.
* Same pattern: `aw_fork` `107a0ea3-...` (hash `-9004198307375759586` vtime `452.356`, JOIN `c39a0b30` postpone failed at 167.41); smoke run `938500f242c5db1a2759c01071d0eb03-68-1`, `aw_fork` `c5b66565-...` (hash `1924285038802384475` vtime `1041.43`, JOINs `d2a9ae08`/`03b9a6d1` postpone failed at 552.65/726.04).

</p>
</details>

---

# Restart deletes the workflow and re-creates it in separate steps: readers get 404, and a failure in between loses the workflow

an acknowledged workflow is never lost

`WorkflowExecutorOps.restart` (`:207`) takes no workflow lock. It calls
`executionDAOFacade.resetWorkflow(workflowId)` (`:259`), which removes the workflow
(`PostgresExecutionDAO.removeWorkflow`: the workflow row is deleted and committed in its own
transaction, then each task is removed in its own transaction), and only afterwards
`createWorkflow` (`:273`) inserts it again. In between:

* any `GET /api/workflow/{id}` returns 404 "No such workflow found by id", although the workflow
  exists before and after;
* if anything fails after the delete commits (a database error in a later `removeTask`, a timeout,
  the server dying), the workflow is gone for good: the `try`/`catch` around `createWorkflow`
  (`:272-276`) does not cover `resetWorkflow`, and nothing else re-creates it. A client that asked
  to restart a finished workflow loses the workflow and its history.

## Reproduction

The transient 404: restart a completed workflow while another client reads it.
29 of 30 restarts made concurrent reads return 404:

```python
#!/usr/bin/env python3
# usage: restart_gap.py BASE_URL [ATTEMPTS]
import json, sys, threading, time, urllib.error, urllib.request

BASE = sys.argv[1].rstrip("/")
ATTEMPTS = int(sys.argv[2]) if len(sys.argv) > 2 else 30

def call(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(BASE + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()

call("POST", "/api/metadata/taskdefs", [{"name": "rs_a", "retryCount": 0, "timeoutSeconds": 300,
     "responseTimeoutSeconds": 60, "ownerEmail": "repro@example.com"}])
call("PUT", "/api/metadata/workflow", [{"name": "rs_wf", "version": 1, "schemaVersion": 2,
     "ownerEmail": "repro@example.com", "restartable": True,
     "tasks": [{"name": "rs_a", "taskReferenceName": f"t{i}", "type": "SIMPLE"} for i in range(1, 4)]}])

def completed_workflow():
    wf_id = call("POST", "/api/workflow/rs_wf?version=1", {})[1]
    done = 0
    while done < 3:
        status, text = call("GET", "/api/tasks/poll/rs_a?workerid=repro")
        if status == 200 and text:
            t = json.loads(text)
            call("POST", "/api/tasks", {"workflowInstanceId": t["workflowInstanceId"], "taskId": t["taskId"],
                                        "status": "COMPLETED"})
            done += t["workflowInstanceId"] == wf_id
        else:
            time.sleep(0.02)
    return wf_id

hits = 0
for i in range(ATTEMPTS):
    wf_id = completed_workflow()
    stop, seen = threading.Event(), []
    def reader():
        while not stop.is_set():
            seen.append(call("GET", f"/api/workflow/{wf_id}?includeTasks=false")[0])
    r = threading.Thread(target=reader); r.start()
    time.sleep(0.05)
    code = call("POST", f"/api/workflow/{wf_id}/restart")[0]
    time.sleep(0.05); stop.set(); r.join()
    if 404 in seen:
        hits += 1
        print(f"attempt {i}: restart of {wf_id} -> {code}; concurrent GETs returned 404 {seen.count(404)} of {len(seen)} times")
print(f"{hits}/{ATTEMPTS} restarts made an existing workflow read as 404")
```

```text
attempt 25: restart of ae326e7f-438e-41f1-b2ec-7a5bac5e7c9e -> 204; concurrent GETs returned 404 7 of 35 times
...
29/30 restarts made an existing workflow read as 404
```

The permanent loss: hold a row lock on one of the workflow's task rows (standing in for a slow or
failing statement) so the restart stops between its two steps, then kill the server
(`docker` containers `conductor1` with curl/jq and `postgres`; uses `rs_wf` from above):

```bash
api()  { docker exec conductor1 curl -s "$@"; }
code() { docker exec conductor1 curl -s -o /dev/null -w '%{http_code}' "$@"; }
wf=$(api -X POST -H 'Content-Type: application/json' -d '{}' 'localhost:8080/api/workflow/rs_wf?version=1')
until [ "$(api "localhost:8080/api/workflow/$wf?includeTasks=false" | jq -r .status)" = COMPLETED ]; do
  t=$(api 'localhost:8080/api/tasks/poll/rs_a?workerid=repro')
  [ -n "$t" ] && api -X POST -H 'Content-Type: application/json' \
    -d "$(echo "$t" | jq '{workflowInstanceId, taskId, status: "COMPLETED"}')" localhost:8080/api/tasks >/dev/null
  sleep 0.2
done
last=$(api "localhost:8080/api/workflow/$wf?includeTasks=true" | jq -r '.tasks[-1].taskId')
docker exec -d postgres psql -U conductor -d conductor -c \
  "BEGIN; SELECT 1 FROM task WHERE task_id = '$last' FOR UPDATE; SELECT pg_sleep(30);"
sleep 1
docker exec -d conductor1 curl -s -X POST "localhost:8080/api/workflow/$wf/restart"
sleep 3
echo "during the restart: GET -> $(code localhost:8080/api/workflow/$wf)"
docker kill conductor1 >/dev/null; docker start conductor1 >/dev/null
until docker exec conductor1 curl -sf localhost:8080/health >/dev/null 2>&1; do sleep 2; done
sleep 35
echo "after the server restarted: GET -> $(code localhost:8080/api/workflow/$wf)"
docker exec postgres psql -U conductor -d conductor -tAc "select count(*) from workflow where workflow_id='$wf'"
```

```text
during the restart: GET -> 404
after the server restarted: GET -> 404
0
```

## Details

* Antithesis run: [`b8a5f6efe2ce16181d566352ee24affb-69-0`](https://orbitinghail.antithesis.com/run?run_id=b8a5f6efe2ce16181d566352ee24affb-69-0)
* Input hash: `-1360018650243880724`
* vtime: `345.9692845148966`
* Version: `40f8cb976` (with the Antithesis assertions of `26ebc1ac3`)

<details><summary>Evidence</summary>
<p>

* Representative: `aw_linear` `0b8aeec8-...` (started by the driver, acknowledged with 200, later terminated at vtime 293.90). At 345.965 conductor2 answered `GET /api/workflow/0b8aeec8-...` with 404 while a restart of it was in progress; in branches continuing past that moment the sweeper processes the workflow again at 361.47 and later, so the restart's re-create had completed.
* Permanent loss in the same run: hash `181549933347922700` vtime `114.164`, a restart of `f0f7c8aa-...` on conductor2 threw a Hikari timeout in `removeTask` (`PostgresExecutionDAO.java:315`, from `removeWorkflow`) after the workflow row's DELETE had committed; nothing re-created it.
* Also `aw_loop` `b6fee158-...`, hash `-1575415030372557224` vtime `437.995`.

</p>
</details>

---

# A terminate that fails after cancelling the tasks leaves the workflow RUNNING, and nothing evaluates it again

every workflow finishes once faults stop

`terminateWorkflow(WorkflowModel, ...)` cancels the non-terminal tasks first: `cancelNonTerminalTasks`
writes each task `CANCELED` and then removes the workflow from `_deciderQueue`
(`WorkflowExecutorOps.java:2048`). Only after that does it save the workflow as `TERMINATED`
(`executionDAOFacade.updateWorkflow(workflow)`, `:896`). If that save fails (a database timeout) or
the server dies in between, the stored workflow stays `RUNNING`, its tasks are `CANCELED`, and it
has no decider-queue entry, so the sweeper never sees it again. It stays `RUNNING` forever, and a
parent waiting on it hangs too.

The decide path reaches this too: when a start's first decide cannot schedule its tasks
(`scheduleTask` → `TerminateWorkflowException`), it terminates the new workflow through the same
method. The start then tries to remove the workflow, which can fail for the same reason, and
the client gets a 500 for a workflow that now exists, `RUNNING`, forever.

Saving the terminal status before dropping the decider-queue entry (or dropping the entry last,
after the save succeeded) would let the sweeper finish the job.

Related: conductor-oss/conductor#1839 (open) reports the same end state, a `RUNNING` workflow
with no `_deciderQueue` entry, for a start that fails between its writes. This is a different
write order, in terminate.

## Details

* Antithesis run: [`3bb940459df538911b62b45accc4e811-69-0`](https://orbitinghail.antithesis.com/run?run_id=3bb940459df538911b62b45accc4e811-69-0)
* Input hash: `-5737502436483899932`
* vtime: `523.038`
* Version: `40f8cb976` (with the Antithesis assertions of `26ebc1ac3`)

<details><summary>Evidence</summary>
<p>

* Representative: `aw_linear` `c066892e-...`, started on conductor2 (thread `exec-10`) at about vtime 185.9. At 191.97 `scheduleTask` → `createTasks` failed with Hikari pool exhaustion ("total=10, active=10, waiting=13"), logging "Execution terminated of workflow: aw_linear.1/c066892e...". The cancel wrote `t1` `CANCELED` (Postgres `modified_on` 22:28:17.6) and removed the decider entry; at 207.85 `updateWorkflow` timed out ("Unable to start workflow: aw_linear"), and at 212.85 the start's cleanup failed too ("Could not remove the workflowId: c066892e..."). Postgres at vtime 523 (psql at the failure moment): status `RUNNING`, `t1` `CANCELED`, no `queue_message` row. No sweeper line mentions the workflow again.
* Same end state with a server death in between: hash `-9115269340665486406` vtime `634.613`, `aw_linear` `23a5cc21-...`: `t1` written `CANCELED` at ~378.4, conductor2 stopped before saving `TERMINATED` (container died at 384.06).
* Through a sweeper decide too: soak run `0136e9658e1666afdb77363ceddda99e-69-0`, hash `-1795292978625203679`, `aw_fork` `17ac1249-...`: at vtime 274.22 a conductor2 sweep's `scheduleTask` failed, the terminate cancelled the tasks and removed the decider entry, and at 354.25 its `updateWorkflow` timed out; the workflow stayed `RUNNING` with no decider entry to the end of the timeline (21 failing checks).
* Counter-example showing the order matters: on the same server, `aw_loop` `9b7a7c13`'s cancel failed at the task write (199.6), before the decider entry was removed, and the sweeper later finished it (`TERMINATED` at 335.8).

</p>
</details>

---

# Starting a sub-workflow can lose its only decider-queue entry: the child stays RUNNING with no tasks, and its parent hangs

every workflow finishes once faults stop

`startWorkflowIdempotent` (used for every `SUB_WORKFLOW` launch) creates the child with
`createAndQueueEvaluationWithLock`: `createWorkflow` writes the row and a default `_deciderQueue`
entry, then `expediteLazyWorkflowEvaluation` (`WorkflowExecutorOps.java:3258`) moves that entry
forward with `queueDAO.postpone`. `PostgresQueueDAO` does not override `postpone`, so this is the
default `remove` followed by `push` (`QueueDAO.java:188-189`), two separate transactions. If the
`push` fails after the `remove` committed (here: Postgres was killed), the catch at `:3421` logs
"Unable to expedite evaluation for newly created workflow {}, leaving default decider queue entry
in place", which is no longer true: the entry is gone. The child is `RUNNING` with no tasks and no
decider entry, so nothing ever evaluates it. The parent's `SUB_WORKFLOW` task stays
`IN_PROGRESS`: the sweeper repairs a sub-workflow task only when the child is terminal, and
nothing re-queues a child from its parent.

A single-statement `postpone` for Postgres (an `UPDATE ... SET deliver_on` / upsert) would remove
the window; the same non-atomic `postpone` also causes the hidden-JOIN issue above.

## Details

* Antithesis run: [`3bb940459df538911b62b45accc4e811-69-0`](https://orbitinghail.antithesis.com/run?run_id=3bb940459df538911b62b45accc4e811-69-0)
* Input hash: `7821351992329169315`
* vtime: `365.169`
* Version: `40f8cb976` (with the Antithesis assertions of `26ebc1ac3`)

<details><summary>Evidence</summary>
<p>

* Parent `aw_sub` `46079844-...`, child `6b69109d-abf5-3030-...`. At about vtime 59.4 conductor1's SUB_WORKFLOW worker created the child (row plus decider entry) and `expediteLazyWorkflowEvaluation` called `postpone`; the `remove` committed. conductor1 was paused 69.5–80.6 and Postgres was killed at 80.56; at 80.60 the `push` failed with EOF and the server logged "Unable to expedite evaluation ... leaving default decider queue entry in place". At 120.55 conductor2 re-ran the task and attached the parent to the existing `RUNNING` child.
* Postgres at vtime 365 (psql at the failure moment): the child is `RUNNING` with no tasks and no `queue_message` row; no sweeper line ever mentions it. The parent is in the decider queue and was swept at 177.8, 241.5 and 357.8 without effect; its `sub` task stays `IN_PROGRESS`.

</p>
</details>

---

# When two decides overlap (a decide outlives its 60 s lock lease), both schedule the same task: scheduleTask ignores the de-duplication createTasks did

a workflow never schedules the same task twice

The workflow execution lock is a lease (`conductor.app.lockLeaseTime`, 60 s by default). A decide
that is blocked longer than that (here: both servers' connection pools were exhausted during
network faults) keeps running after its lease expired, and the sweeper can take the lock and
decide the same workflow at the same time. Postgres has a guard against two decides creating the
same task: `PostgresExecutionDAO.createTasks` inserts a `task_scheduled` row per
`(workflow, referenceTaskName_retryCount)` and silently skips a task whose key exists, returning
only the tasks it created. But `WorkflowExecutorOps.scheduleTask` ignores that return value
(`executionDAOFacade.createTasks(tasks)`, `WorkflowExecutorOps.java:2555`): it goes on to start the
synchronous system tasks it was given and saves them with the unconditional
`executionDAOFacade.updateTask` (an upsert, which also adds the `workflow_to_task` mapping), and
queues the rest. So the task the guard rejected is stored anyway, and the workflow has two copies
of the same task.

Related: conductor-oss/conductor#1835 / #1836 (open PR) cover a decide that outlived its lease
overwriting a finished *workflow*; this is the same overlap creating duplicate *tasks*, through
the `createTasks` result being ignored.

## Details

* Antithesis run: [`bac5f438ed9b88ba524e36987f73a423-69-0`](https://orbitinghail.antithesis.com/run?run_id=bac5f438ed9b88ba524e36987f73a423-69-0)
* Input hash: `2275555976239137250`
* vtime: `197.66422015824355`
* Version: `40f8cb976` (with the Antithesis assertions of `26ebc1ac3`)

<details><summary>Evidence</summary>
<p>

* `aw_fork` `94ee384f-...`, started by the driver (not retried, restarted or terminated). The workflow was created at server time 23:08:49.2. Both servers' Hikari pools were exhausted from about vtime 85 ("Connection is not available ... total=10, active=10"), and conductor1 was paused for 35.8 s at vtime 97.3.
* At server time 23:10:44.36 (vtime 140.26) the conductor1 sweeper logged "Running sweeper for workflow 94ee384f-...", which it logs only after acquiring the workflow lock, while another decide of the same workflow was still in progress: it wrote the workflow's first tasks at 23:10:49.6 (Postgres `created_on`).
* Postgres at the failure moment (psql): two `FORK` tasks with `referenceTaskName` `fork`, `seq` 1, `retryCount` 0: `ae0b9246-...` (`scheduledTime` 23:10:47.6, created 23:10:49.6, has the `task_scheduled` row `fork_0`) and `2ae990e4-...` (`scheduledTime` 23:11:04.6, created 23:11:39.8, no `task_scheduled` row, so it was stored by `updateTask`, not `createTasks`).
* The late decide can also insert tasks it never stored. Soak run `0136e9658e1666afdb77363ceddda99e-69-0`, hash `6372851736198909347`, vtime `264.33`, `aw_fork` `3ade453b-...`: Postgres holds the stored fork expansion (`f1`, `f2`, `f3`, `join`, created 01:47:15.20, with `task_scheduled` rows) and a second copy of all four, `CANCELED`, with `scheduledTime` 01:45:02–01:45:25 but created 01:47:26.66 and no `task_scheduled` rows. A decide computed that expansion at 01:45, never stored it, was still running more than two minutes later, and ended the workflow from its in-memory copy: `cancelNonTerminalTasks` saved the never-stored tasks with `updateTask` (an upsert), which inserted them.
* The late decide can also overwrite an acknowledged terminate: same soak run, hash `4991112111328143929`, vtime `314.593`, `aw_fork` `cd74504e-...`. A conductor2 sweep took the lock at vtime 132.80 and stalled for 2.5 minutes (lease expired at 01:46:15); the driver's terminate was acknowledged at 265.89 (Postgres: `TERMINATED`, reason `driver`); at 287.56 the stale decide's `scheduleTask` failed, it ended the workflow from its stale `RUNNING` copy, and Postgres at 314.59 shows `FAILED` ("Error scheduling tasks"), with the two never-stored retries upserted. This end state (a stale decide overwriting a finished workflow) is what conductor-oss/conductor#1835 describes.
* The late decide can be the start request's own first decide: same soak run, hash `4695249972213559279`, vtime `193`, `aw_fork` `505d73db-...` was read `COMPLETED` (the sweeper had run it to completion after the start's lease expired), then `FAILED` with its fork branches `CANCELED`: at server time 01:46:16.709 the start request's thread (`conductor2` `http-nio-8080-exec-1`) logged "Error scheduling tasks: [460cc00a-..., 0c84c97b-..., ...]" and "Execution terminated of workflow: aw_fork.1/505d73db-....RUNNING", and ended it from that stale copy.

</p>
</details>

---

# The search index keeps a workflow RUNNING forever when the index write after its last update fails

the search index agrees with the store once faults stop

`ExecutionDAOFacade.updateWorkflow` (`ExecutionDAOFacade.java:308`) commits the workflow to the
execution store (`executionDAO.updateWorkflow`, `:314`) and then writes the search index in a
separate step (`indexDAO.indexWorkflow`, `:343`, its own transaction in `PostgresIndexDAO`). If the
index write fails after the store commit (a database timeout, a connection error, the server
dying), the exception propagates, but the store already has the new state. When that update was
the workflow's last one, which is the case for the update that makes it terminal, nothing ever
writes the workflow again, and nothing reconciles the index with the store. Search
(`GET /api/workflow/search`, and the UI's workflow list) shows the old status forever, while
`GET /api/workflow/{id}` shows the real one.

Possibly the cause of conductor-oss/conductor#471 (open: "Workflow Status not mark as completed on
Listing page", the list shows RUNNING while the details show COMPLETED; cause not identified there).

## Details

* Antithesis run: [`bac5f438ed9b88ba524e36987f73a423-69-0`](https://orbitinghail.antithesis.com/run?run_id=bac5f438ed9b88ba524e36987f73a423-69-0)
* Input hash: `-756910529319584922`
* vtime: `496.1721559660509`
* Version: `40f8cb976` (with the Antithesis assertions of `26ebc1ac3`)

<details><summary>Evidence</summary>
<p>

* `aw_loop` `feb706cc-...`. The conductor1 sweeper (`sweeper-thread-2`) decided it during network faults; `scheduleTask` failed, and the decide ended the workflow `FAILED` ("Error scheduling tasks: [f9571c5e-...]"). At server time 23:11:32.985 the terminate logged "Error removing workflow: feb706cc-... from decider queue" and called `updateWorkflow` (the stored `endTime` and `updatedTime` are 23:11:32.985). The store write committed at 23:11:37.66 (Postgres `modified_on`). The index write did not happen: at 23:11:55.871 the same thread logged "Error running sweep for feb706cc-..., error = HikariPool-1 - Interrupted during connection acquisition".
* At the failure moment (psql), `workflow` has status `FAILED`, `workflow_index` has status `RUNNING` with `update_time` 1970-01-01 (the row from the workflow's creation). Faults had stopped and the driver had drained every workflow; the index was re-read for 30 s.
* Also hash `369164186226411407` vtime `680.559`: `8106046f-...` store `TIMED_OUT`, index `RUNNING`.

</p>
</details>

---

# Rerunning a workflow from its FORK_JOIN task leaves the FORK SCHEDULED forever

every workflow finishes once faults stop

`POST /api/workflow/{id}/rerun` with `reRunFromTaskId` set to a static `FORK_JOIN` task removes
every task after the fork (`undoAfter`) and, because the FORK is a synchronous system task,
"starts the synchronous system task directly" (`WorkflowExecutorOps.java:3036-3041`):
`systemTaskRegistry.get(...).start(...)`. `Fork.start` is the default no-op; a FORK is only ever
completed by `ForkJoinTaskMapper` when it is scheduled. So the FORK stays `SCHEDULED`, and every
later decide re-derives it as pending, drops it in `dedupAndAddTasks` because it already exists,
and never re-creates the branches. Only `FORK_JOIN_DYNAMIC` is special-cased here. The rerun
returns 200 and the workflow stays `RUNNING` with a single `SCHEDULED` FORK forever. No faults are
needed.

## Reproduction

`rerun_bugs.py` below (case A) runs a two-branch fork to completion, reruns it from the fork, and
reads it 20 s later:

```text
A: rerun from fork -> 200; 20 s later: RUNNING [('fork', 0, 'SCHEDULED')]
```

```python
#!/usr/bin/env python3
# usage: rerun_bugs.py BASE_URL   (cases A and B of the two rerun issues)
import json, sys, time, urllib.error, urllib.request

BASE = sys.argv[1].rstrip("/")

def call(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(BASE + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()

def wf(wf_id): return json.loads(call("GET", f"/api/workflow/{wf_id}?includeTasks=true")[1])
def tasks(w): return [(t["referenceTaskName"], t["retryCount"], t["status"]) for t in w["tasks"]]

def work(task_type, wf_id, status="COMPLETED"):
    while True:  # poll until a task of wf_id arrives, then update it
        code, text = call("GET", f"/api/tasks/poll/{task_type}?workerid=repro")
        if code == 200 and text:
            t = json.loads(text)
            call("POST", "/api/tasks", {"workflowInstanceId": t["workflowInstanceId"], "taskId": t["taskId"],
                                        "status": status if t["workflowInstanceId"] == wf_id else "COMPLETED",
                                        "outputData": {"v": 1}})
            if t["workflowInstanceId"] == wf_id:
                return t
        time.sleep(0.05)

def wait_status(wf_id, status):
    for _ in range(120):
        w = wf(wf_id)
        if w["status"] == status:
            return w
        time.sleep(0.25)
    return wf(wf_id)

call("POST", "/api/metadata/taskdefs", [{"name": n, "retryCount": 1, "retryDelaySeconds": 0, "timeoutSeconds": 300,
     "responseTimeoutSeconds": 60, "ownerEmail": "repro@example.com"} for n in ("rr_a", "rr_b")])
call("PUT", "/api/metadata/workflow", [
    {"name": "rr_fork", "version": 1, "schemaVersion": 2, "ownerEmail": "repro@example.com",
     "tasks": [{"name": "fork", "taskReferenceName": "fork", "type": "FORK_JOIN",
                "forkTasks": [[{"name": "rr_a", "taskReferenceName": "f1", "type": "SIMPLE"}],
                              [{"name": "rr_b", "taskReferenceName": "f2", "type": "SIMPLE"}]]},
               {"name": "join", "taskReferenceName": "join", "type": "JOIN", "joinOn": ["f1", "f2"]}]},
    {"name": "rr_linear", "version": 1, "schemaVersion": 2, "ownerEmail": "repro@example.com",
     "tasks": [{"name": "rr_a", "taskReferenceName": "t1", "type": "SIMPLE"},
               {"name": "rr_b", "taskReferenceName": "t2", "type": "SIMPLE"}]}])

# A: rerun from the FORK
wf_id = call("POST", "/api/workflow/rr_fork?version=1", {})[1]
work("rr_a", wf_id); work("rr_b", wf_id)
w = wait_status(wf_id, "COMPLETED")
fork_id = next(t["taskId"] for t in w["tasks"] if t["referenceTaskName"] == "fork")
code, _ = call("POST", f"/api/workflow/{wf_id}/rerun", {"reRunFromWorkflowId": wf_id, "reRunFromTaskId": fork_id})
time.sleep(20)
w = wf(wf_id)
print(f"A: rerun from fork -> {code}; 20 s later: {w['status']} {tasks(w)}")

# B: rerun from a later task brings back a superseded attempt of an earlier task
wf_id = call("POST", "/api/workflow/rr_linear?version=1", {})[1]
work("rr_a", wf_id, "FAILED")   # t1 attempt 0 fails and is retried
work("rr_a", wf_id)             # t1 attempt 1 completes
work("rr_b", wf_id)             # t2 completes
w = wait_status(wf_id, "COMPLETED")
print(f"B: before the rerun: {w['status']} {tasks(w)}")
t2_id = next(t["taskId"] for t in w["tasks"] if t["referenceTaskName"] == "t2")
code, _ = call("POST", f"/api/workflow/{wf_id}/rerun", {"reRunFromWorkflowId": wf_id, "reRunFromTaskId": t2_id})
time.sleep(2)
w = wf(wf_id)
print(f"B: rerun from t2 -> {code}; then: {w['status']} {tasks(w)}")
code, text = call("GET", "/api/tasks/poll/rr_a?workerid=repro")
if code == 200 and text:
    t = json.loads(text)
    print(f"B: poll rr_a handed out {t['referenceTaskName']} retryCount={t['retryCount']} of workflow {t['workflowInstanceId']}")
```

## Details

* Antithesis run: [`bac5f438ed9b88ba524e36987f73a423-69-0`](https://orbitinghail.antithesis.com/run?run_id=bac5f438ed9b88ba524e36987f73a423-69-0)
* Input hash: `-3581441279438904465`
* vtime: `322.188`
* Version: `40f8cb976` (with the Antithesis assertions of `26ebc1ac3`)

<details><summary>Evidence</summary>
<p>

* `aw_fork` `ff35a132-...` was `COMPLETED`; at server time 23:09:35.233 (no faults active) the driver reran it from task `fork`. Postgres at the failure moment: workflow `RUNNING` (`previousStatus` `COMPLETED`), its only task `fork` `0f13f376-...` `SCHEDULED`, `startTime` 0, last modified 23:09:35.237; the decider entry is present and the sweeper swept it at vtime 101.1, 192.1 and 253.1 without effect.
* Same state: hash `4127984811588972912` vtime `358.378` (`836c00dd-...`, `8e73212b-...`).
* Related but different: conductor-oss/conductor#310 (rerun from a task inside a fork deletes the other branches).

</p>
</details>

---

# A rerun re-dispatches superseded attempts of earlier tasks (failed or timed-out attempts that were already retried)

every workflow finishes once faults stop

`finalizeRerun` (`WorkflowExecutorOps.java:3086`) resets, re-saves and re-queues every task for
which `StandardDriver.runsAgainOnRerun` is true (`StandardDriver.java:217`: terminal and not
successful), other than the rerun task itself (`:3124`). That includes attempts that failed or
timed out **and were already retried** by later attempts that completed: rerunning a workflow from
a later task resets those old attempts to `SCHEDULED` and hands them to workers again, so steps
that already succeeded (as a later attempt) run a second time.

It can also hang the workflow: the reset attempt keeps `retried=true`, and `DeciderService.decide`
skips retried tasks (`DeciderService.java:157`), so if its worker never answers, no response
timeout fires for it, and the workflow cannot complete (`checkTasksForWorkflowCompletion` waits
for it). The sweeper's repair only re-queues `SCHEDULED` tasks, so once it is `IN_PROGRESS`, the
workflow stays `RUNNING` forever.

## Reproduction

Case B of `rerun_bugs.py` in the issue above: `t1` attempt 0 fails, attempt 1 completes, `t2`
completes; a rerun from `t2` resets `t1` attempt 0 and a poll hands it out again:

```text
B: before the rerun: COMPLETED [('t1', 0, 'FAILED'), ('t1', 1, 'COMPLETED'), ('t2', 0, 'COMPLETED')]
B: rerun from t2 -> 200; then: RUNNING [('t1', 0, 'SCHEDULED'), ('t1', 1, 'COMPLETED'), ('t2', 0, 'SCHEDULED')]
B: poll rr_a handed out t1 retryCount=0 of workflow 1e605a13-7bb6-42ec-af4e-25a23ca08b27
```

## Details

* Antithesis run: [`bac5f438ed9b88ba524e36987f73a423-69-0`](https://orbitinghail.antithesis.com/run?run_id=bac5f438ed9b88ba524e36987f73a423-69-0)
* Input hash: `-8413495321397590462`
* vtime: `527.310`
* Version: `40f8cb976` (with the Antithesis assertions of `26ebc1ac3`)

<details><summary>Evidence</summary>
<p>

* `aw_fork` `1faec35b-...` was `COMPLETED` with attempts #0 and #1 of `f1`, `f2`, `f3` `TIMED_OUT` (retried) and #2 `COMPLETED`. At server time 23:10:47.353 it was rerun (from `t3`). All six old attempts were reset to `SCHEDULED` (all with `startTime` 23:10:47.357) and queued; the driver completed five, and `f3#1` (`9691afb6-...`, polled at 23:10:48.518) was never answered.
* Postgres at the failure moment: workflow `RUNNING`, `f3#1` `IN_PROGRESS` with `retried=true` and no queue message, decider entry present, no lock row; swept about once a second from vtime 270 to 319 without effect.

</p>
</details>

---

# A decide's response timeout overwrites a worker's COMPLETED: the task flips to TIMED_OUT and runs again

a completed task stays completed

A decide (holding the workflow lock) finds a task past its `responseTimeoutSeconds`, marks it
`TIMED_OUT` on its in-memory copy (`DeciderService.java:218-219`, queued for saving at `:236`),
creates the retry attempt (`scheduleTask` → `createTasks`), and finally saves the old attempt with
the unconditional `executionDAOFacade.updateTasks` → `updateTask` (`WorkflowExecutorOps.java:1872`,
`ExecutionDAOFacade.java:623/564`). A worker's `POST /api/tasks` takes no workflow lock; its own
write is conditional (`updateTaskIfNotTerminal`) so that, in the code's words, a finished task
"is never undone". But when the worker's `COMPLETED` lands after the decide read the task and
before the decide saves it, the decide's save overwrites it: the task goes from `COMPLETED` (with
the worker's output, already visible to readers) to `TIMED_OUT` with no output, and its retry
attempt runs the step again. A JOIN evaluated in between (JOINs are evaluated without the
workflow lock) can complete on the overwritten attempt, so the workflow moves past the JOIN while
the branch's latest attempt is still running.

This is the same unconditional save from a stale copy as the terminate issue above, on the
decide path. A decide is slow enough for this when the database is slow (here: network faults
between the server and Postgres); the 60 s lock lease does not have to expire.

## Details

* Antithesis run: [`bac5f438ed9b88ba524e36987f73a423-69-0`](https://orbitinghail.antithesis.com/run?run_id=bac5f438ed9b88ba524e36987f73a423-69-0)
* Input hash: `7269395476350481555`
* vtime: `49.005`
* Version: `40f8cb976` (with the Antithesis assertions of `26ebc1ac3`)

<details><summary>Evidence</summary>
<p>

* `aw_fork` `3fd4e6e7-...`: a conductor1 sweep of the workflow started at vtime 39.69 and stalled through conductor1 clogs and partitions (40.2–45); the workflow was under 30 s old, so the lock lease had not expired. The worker's `COMPLETED` of `f3` (output `v=9`) was acknowledged and read back as `COMPLETED`; the decide then saved `f3` as `TIMED_OUT` with no output, which the next read showed.
* Same: hash `3864063445736496537` vtime `245.05` (`e40c4b30-...` `t1`), where a conductor2 sweep held the lock across conductor2–Postgres partitions (another sweep logged "Couldn't acquire lock" at 235.8).
* JOIN consequence: hash `7909817344979682414` vtime `91.74` (`aw_fork` `1b5e995b-...`): the JOIN `COMPLETED` while `f3`'s latest attempt was `SCHEDULED`/`IN_PROGRESS` (property `a join completes only after every branch completes`, 13 failing reads of this workflow).

</p>
</details>
