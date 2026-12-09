#!/usr/bin/env python3
"""Reproduces: two concurrent retries (or a retry and a restart) of the same failed workflow
schedule the same task twice.

Usage: retry_race.py BASE_URL [ATTEMPTS]
"""
import json
import sys
import threading
import time
import urllib.error
import urllib.request

BASE = sys.argv[1].rstrip("/")
ATTEMPTS = int(sys.argv[2]) if len(sys.argv) > 2 else 50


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
        {"name": "retry_a", "retryCount": 0, "timeoutSeconds": 300, "responseTimeoutSeconds": 60,
         "ownerEmail": "repro@example.com"}])
    status, text = call("PUT", "/api/metadata/workflow", [{
        "name": "retry_wf", "version": 1, "schemaVersion": 2, "ownerEmail": "repro@example.com",
        "restartable": True,
        "tasks": [{"name": "retry_a", "taskReferenceName": "t1", "type": "SIMPLE"}]}])
    assert status // 100 == 2, text


def failed_workflow():
    status, wf_id = call("POST", "/api/workflow/retry_wf?version=1", {})
    assert status == 200, wf_id
    for _ in range(100):
        status, text = call("GET", "/api/tasks/poll/retry_a?workerid=repro")
        if status == 200 and text:
            t = json.loads(text)
            call("POST", "/api/tasks", {"workflowInstanceId": t["workflowInstanceId"],
                                        "taskId": t["taskId"], "status": "FAILED_WITH_TERMINAL_ERROR",
                                        "reasonForIncompletion": "repro"})
            if t["workflowInstanceId"] == wf_id:
                break
        time.sleep(0.02)
    for _ in range(100):
        wf = json.loads(call("GET", f"/api/workflow/{wf_id}")[1])
        if wf["status"] == "FAILED":
            return wf_id
        time.sleep(0.05)
    raise RuntimeError("workflow did not fail")


def main():
    setup()
    bad = 0
    for i in range(ATTEMPTS):
        wf_id = failed_workflow()
        ops = ["retry", "retry"] if i % 2 == 0 else ["retry", "restart"]
        results = []
        threads = [threading.Thread(target=lambda op=op: results.append(
            (op, call("POST", f"/api/workflow/{wf_id}/{op}")[0]))) for op in ops]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        time.sleep(0.3)
        wf = json.loads(call("GET", f"/api/workflow/{wf_id}?includeTasks=true")[1])
        keys = [(t["referenceTaskName"], t["retryCount"]) for t in wf["tasks"]]
        dups = sorted({k for k in keys if keys.count(k) > 1})
        live = [(t["referenceTaskName"], t["retryCount"], t["status"]) for t in wf["tasks"]
                if t["status"] in ("SCHEDULED", "IN_PROGRESS")]
        if dups or len(live) > 1:
            bad += 1
            print(f"attempt {i} ({'+'.join(op for op, _ in results)} -> {[c for _, c in results]}): "
                  f"workflow {wf_id} {wf['status']} duplicates={dups} unfinished={live}")
    print(f"{bad}/{ATTEMPTS} workflows got the same task scheduled more than once")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
