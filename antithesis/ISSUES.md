# Findings from the Antithesis workload

Issues found by the `conductor/` workload, written in GitHub issue format and ready to file.
Each is one root cause. Trackers searched for duplicates: `conductor-oss/conductor` on GitHub
(open and closed). The git origin's own tracker (`avpai-dinosaur/conductor` on
github.int.exe.xyz) could not be searched from this machine, so status there is **unchecked**.

Runs referenced below are on the `orbitinghail` tenant.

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
* Other failures of this property in the run are conductor-oss/conductor#1839 (workflow left `RUNNING` with no tasks when a start fails between its writes), e.g. hash `1405573213749186913` vtime `350.97`.

</p>
</details>
