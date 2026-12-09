#!/usr/bin/env python3
"""Reproduces two rerun problems on a completed workflow, with no faults:

A. POST /api/workflow/{id}/rerun from a FORK_JOIN task leaves the FORK SCHEDULED forever.
B. A rerun from a later task resets the earlier, superseded (failed and retried) attempts of
   other tasks to SCHEDULED and hands them to workers again.

Usage: rerun_bugs.py BASE_URL
"""
import json
import sys
import time
import urllib.error
import urllib.request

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


def wf(wf_id):
    return json.loads(call("GET", f"/api/workflow/{wf_id}?includeTasks=true")[1])


def tasks(w):
    return [(t["referenceTaskName"], t["retryCount"], t["status"]) for t in w["tasks"]]


def work(task_type, wf_id, status="COMPLETED"):
    """Polls until it gets a task of wf_id, and updates it."""
    for _ in range(200):
        code, text = call("GET", f"/api/tasks/poll/{task_type}?workerid=repro")
        if code == 200 and text:
            t = json.loads(text)
            if t["workflowInstanceId"] == wf_id:
                call("POST", "/api/tasks", {"workflowInstanceId": wf_id, "taskId": t["taskId"],
                                            "status": status, "outputData": {"v": 1}})
                return t
            call("POST", "/api/tasks", {"workflowInstanceId": t["workflowInstanceId"],
                                        "taskId": t["taskId"], "status": "COMPLETED"})
        time.sleep(0.05)
    raise RuntimeError(f"no {task_type} task for {wf_id}")


def wait_status(wf_id, status, seconds=30):
    for _ in range(seconds * 4):
        w = wf(wf_id)
        if w["status"] == status:
            return w
        time.sleep(0.25)
    return wf(wf_id)


def setup():
    call("POST", "/api/metadata/taskdefs", [
        {"name": n, "retryCount": 1, "retryDelaySeconds": 0, "timeoutSeconds": 300,
         "responseTimeoutSeconds": 60, "ownerEmail": "repro@example.com"} for n in ("rr_a", "rr_b")])
    code, text = call("PUT", "/api/metadata/workflow", [
        {"name": "rr_fork", "version": 1, "schemaVersion": 2, "ownerEmail": "repro@example.com",
         "tasks": [
             {"name": "fork", "taskReferenceName": "fork", "type": "FORK_JOIN",
              "forkTasks": [[{"name": "rr_a", "taskReferenceName": "f1", "type": "SIMPLE"}],
                            [{"name": "rr_b", "taskReferenceName": "f2", "type": "SIMPLE"}]]},
             {"name": "join", "taskReferenceName": "join", "type": "JOIN", "joinOn": ["f1", "f2"]}]},
        {"name": "rr_linear", "version": 1, "schemaVersion": 2, "ownerEmail": "repro@example.com",
         "tasks": [{"name": "rr_a", "taskReferenceName": "t1", "type": "SIMPLE"},
                   {"name": "rr_b", "taskReferenceName": "t2", "type": "SIMPLE"}]}])
    assert code // 100 == 2, text


def case_a():
    wf_id = call("POST", "/api/workflow/rr_fork?version=1", {})[1]
    work("rr_a", wf_id)
    work("rr_b", wf_id)
    w = wait_status(wf_id, "COMPLETED")
    fork_id = next(t["taskId"] for t in w["tasks"] if t["referenceTaskName"] == "fork")
    code, _ = call("POST", f"/api/workflow/{wf_id}/rerun", {"reRunFromWorkflowId": wf_id, "reRunFromTaskId": fork_id})
    time.sleep(20)  # several decider/sweeper passes
    w = wf(wf_id)
    print(f"A: rerun from fork -> {code}; 20 s later: {w['status']} {tasks(w)}")
    return w["status"] == "RUNNING" and tasks(w) == [("fork", 0, "SCHEDULED")]


def case_b():
    wf_id = call("POST", "/api/workflow/rr_linear?version=1", {})[1]
    work("rr_a", wf_id, "FAILED")      # t1 attempt 0 fails; the task is retried
    work("rr_a", wf_id)                # t1 attempt 1 completes
    work("rr_b", wf_id)                # t2 completes
    w = wait_status(wf_id, "COMPLETED")
    print(f"B: before the rerun: {w['status']} {tasks(w)}")
    t2_id = next(t["taskId"] for t in w["tasks"] if t["referenceTaskName"] == "t2")
    code, _ = call("POST", f"/api/workflow/{wf_id}/rerun", {"reRunFromWorkflowId": wf_id, "reRunFromTaskId": t2_id})
    time.sleep(2)
    w = wf(wf_id)
    print(f"B: rerun from t2 -> {code}; then: {w['status']} {tasks(w)}")
    code, text = call("GET", "/api/tasks/poll/rr_a?workerid=repro")
    handed = json.loads(text) if code == 200 and text else None
    if handed:
        print(f"B: poll rr_a handed out {handed['referenceTaskName']} retryCount={handed['retryCount']} "
              f"of workflow {handed['workflowInstanceId']}")
    return any(t[0] == "t1" and t[1] == 0 and t[2] in ("SCHEDULED", "IN_PROGRESS") for t in tasks(wf(wf_id)))


setup()
a = case_a()
b = case_b()
print(f"A reproduced: {a}; B reproduced: {b}")
sys.exit(1 if a or b else 0)
