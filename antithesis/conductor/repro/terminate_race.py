#!/usr/bin/env python3
"""Reproduces: terminating a workflow while a task completion is being decided leaves the
workflow TERMINATED with tasks that are not finished (and still pollable), and can overwrite the
COMPLETED task as CANCELED.

Usage: terminate_race.py BASE_URL [ATTEMPTS]     e.g. http://localhost:8080 200
Needs a Conductor server (any persistence). Uses only the REST API.
"""
import json
import random
import sys
import threading
import time
import urllib.error
import urllib.request

BASE = sys.argv[1].rstrip("/")
ATTEMPTS = int(sys.argv[2]) if len(sys.argv) > 2 else 200


def call(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(BASE + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            text = r.read().decode()
            return r.status, text
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def setup():
    call("POST", "/api/metadata/taskdefs", [
        {"name": n, "retryCount": 0, "timeoutSeconds": 300, "responseTimeoutSeconds": 60,
         "ownerEmail": "repro@example.com"} for n in ("repro_a", "repro_b")])
    status, text = call("PUT", "/api/metadata/workflow", [{
        "name": "repro_linear", "version": 1, "schemaVersion": 2, "ownerEmail": "repro@example.com",
        "tasks": [
            {"name": "repro_a", "taskReferenceName": "t1", "type": "SIMPLE"},
            {"name": "repro_b", "taskReferenceName": "t2", "type": "SIMPLE"},
        ]}])
    assert status // 100 == 2, text


def attempt():
    status, wf_id = call("POST", "/api/workflow/repro_linear?version=1", {})
    assert status == 200, wf_id
    # Take t1, as a worker would.
    for _ in range(50):
        status, text = call("GET", "/api/tasks/poll/repro_a?workerid=repro")
        if status == 200 and text:
            t1 = json.loads(text)
            if t1["workflowInstanceId"] == wf_id:
                break
            # a leftover from an earlier attempt: finish it and keep polling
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
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    time.sleep(0.3)
    _, text = call("GET", f"/api/workflow/{wf_id}?includeTasks=true")
    wf = json.loads(text)
    open_tasks = [(t["referenceTaskName"], t["status"]) for t in wf["tasks"]
                  if t["status"] in ("SCHEDULED", "IN_PROGRESS")]
    t1_now = next(t for t in wf["tasks"] if t["taskId"] == t1["taskId"])
    return wf_id, wf["status"], open_tasks, results, t1_now["status"]


def main():
    setup()
    orphaned = 0
    for i in range(ATTEMPTS):
        wf_id, status, open_tasks, results, t1_status = attempt()
        if status == "TERMINATED" and open_tasks:
            orphaned += 1
            print(f"attempt {i}: workflow {wf_id} is TERMINATED but has unfinished tasks {open_tasks};"
                  f" t1={t1_status}; update={results['update'][0]} terminate={results['terminate'][0]}")
            # The orphaned task is still handed to workers:
            status_code, text = call("GET", "/api/tasks/poll/repro_b?workerid=repro")
            if status_code == 200 and text:
                t = json.loads(text)
                print(f"  poll repro_b handed out task {t['taskId']} of workflow {t['workflowInstanceId']}"
                      f" (status {t['status']})")
    print(f"{orphaned}/{ATTEMPTS} terminated workflows kept unfinished tasks")
    sys.exit(1 if orphaned else 0)


if __name__ == "__main__":
    main()
