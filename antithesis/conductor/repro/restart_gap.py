#!/usr/bin/env python3
"""Reproduces: POST /api/workflow/{id}/restart deletes the workflow and re-creates it in separate
steps, so a concurrent GET of an existing workflow returns 404.

Usage: restart_gap.py BASE_URL [ATTEMPTS]
"""
import json
import sys
import threading
import time
import urllib.error
import urllib.request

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


def setup():
    call("POST", "/api/metadata/taskdefs", [
        {"name": "rs_a", "retryCount": 0, "timeoutSeconds": 300, "responseTimeoutSeconds": 60,
         "ownerEmail": "repro@example.com"}])
    status, text = call("PUT", "/api/metadata/workflow", [{
        "name": "rs_wf", "version": 1, "schemaVersion": 2, "ownerEmail": "repro@example.com",
        "restartable": True,
        "tasks": [{"name": "rs_a", "taskReferenceName": f"t{i}", "type": "SIMPLE"} for i in range(1, 4)]}])
    assert status // 100 == 2, text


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


def main():
    setup()
    hits = 0
    for i in range(ATTEMPTS):
        wf_id = completed_workflow()
        stop = threading.Event()
        seen = []

        def reader():
            while not stop.is_set():
                seen.append(call("GET", f"/api/workflow/{wf_id}?includeTasks=false")[0])

        r = threading.Thread(target=reader)
        r.start()
        time.sleep(0.05)
        code = call("POST", f"/api/workflow/{wf_id}/restart")[0]
        time.sleep(0.05)
        stop.set()
        r.join()
        if 404 in seen:
            hits += 1
            print(f"attempt {i}: restart of {wf_id} -> {code}; concurrent GETs returned 404 "
                  f"{seen.count(404)} of {len(seen)} times")
    print(f"{hits}/{ATTEMPTS} restarts made an existing workflow read as 404")
    sys.exit(1 if hits else 0)


if __name__ == "__main__":
    main()
