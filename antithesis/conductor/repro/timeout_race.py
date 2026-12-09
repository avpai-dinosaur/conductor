#!/usr/bin/env python3
"""Reproduces: when one decide times out two fork branches, and the second has no retries left,
the workflow ends TIMED_OUT but the first branch is never saved as timed out: it stays IN_PROGRESS.

Usage: timeout_race.py BASE_URL [ATTEMPTS]
"""
import json
import sys
import time
import urllib.error
import urllib.request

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


def setup():
    # Branch a may retry once; branch b may not. Both time out 2 s after a worker takes them.
    call("POST", "/api/metadata/taskdefs", [
        {"name": "to_a", "retryCount": 1, "retryDelaySeconds": 0, "timeoutSeconds": 60,
         "responseTimeoutSeconds": 2, "timeoutPolicy": "RETRY", "ownerEmail": "repro@example.com"},
        {"name": "to_b", "retryCount": 0, "timeoutSeconds": 60,
         "responseTimeoutSeconds": 2, "timeoutPolicy": "RETRY", "ownerEmail": "repro@example.com"}])
    status, text = call("PUT", "/api/metadata/workflow", [{
        "name": "to_fork", "version": 1, "schemaVersion": 2, "ownerEmail": "repro@example.com",
        "tasks": [
            {"name": "fork", "taskReferenceName": "fork", "type": "FORK_JOIN",
             "forkTasks": [[{"name": "to_a", "taskReferenceName": "a", "type": "SIMPLE"}],
                           [{"name": "to_b", "taskReferenceName": "b", "type": "SIMPLE"}]]},
            {"name": "join", "taskReferenceName": "join", "type": "JOIN", "joinOn": ["a", "b"]}]}])
    assert status // 100 == 2, text


def take(task_type, wf_id):
    for _ in range(100):
        status, text = call("GET", f"/api/tasks/poll/{task_type}?workerid=repro")
        if status == 200 and text:
            t = json.loads(text)
            if t["workflowInstanceId"] == wf_id:
                return t
        time.sleep(0.05)
    raise RuntimeError(f"{task_type} never polled")


def main():
    setup()
    bad = 0
    for i in range(ATTEMPTS):
        wf_id = call("POST", "/api/workflow/to_fork?version=1", {})[1]
        # A worker takes both branches and never answers (it crashed).
        take("to_a", wf_id)
        take("to_b", wf_id)
        for _ in range(120):
            wf = json.loads(call("GET", f"/api/workflow/{wf_id}?includeTasks=true")[1])
            if wf["status"] != "RUNNING":
                break
            time.sleep(0.5)
        tasks = [(t["referenceTaskName"], t["retryCount"], t["status"]) for t in wf["tasks"]]
        open_tasks = [t for t in tasks if t[2] in ("SCHEDULED", "IN_PROGRESS")]
        print(f"attempt {i}: workflow {wf_id} {wf['status']} tasks={tasks}")
        if wf["status"] != "RUNNING" and open_tasks:
            bad += 1
    print(f"{bad}/{ATTEMPTS} finished workflows kept unfinished tasks")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
