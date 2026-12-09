#!/bin/bash
# Shows that a server dying in the middle of POST /restart loses the workflow for good: restart
# commits the DELETE of the workflow row first, and re-creates it only after deleting each task.
# A row lock held on one task (standing in for a slow or failing statement) keeps the restart
# between the two steps; then the server is killed.
#   restart_loss.sh   (containers conductor1 and postgres, e.g. from run.sh; needs jq on the host)
set -u
api() { docker exec conductor1 curl -s "$@"; }
code() { docker exec conductor1 curl -s -o /dev/null -w '%{http_code}' "$@"; }
api -X POST -H 'Content-Type: application/json' localhost:8080/api/metadata/taskdefs \
  -d '[{"name":"rs_a","retryCount":0,"timeoutSeconds":300,"responseTimeoutSeconds":60,"ownerEmail":"repro@example.com"}]' >/dev/null
api -X PUT -H 'Content-Type: application/json' localhost:8080/api/metadata/workflow \
  -d '[{"name":"rs_wf","version":1,"schemaVersion":2,"ownerEmail":"repro@example.com","restartable":true,"tasks":[{"name":"rs_a","taskReferenceName":"t1","type":"SIMPLE"},{"name":"rs_a","taskReferenceName":"t2","type":"SIMPLE"},{"name":"rs_a","taskReferenceName":"t3","type":"SIMPLE"}]}]' >/dev/null
wf=$(api -X POST -H 'Content-Type: application/json' -d '{}' 'localhost:8080/api/workflow/rs_wf?version=1')
until [ "$(api "localhost:8080/api/workflow/$wf?includeTasks=false" | jq -r .status)" = COMPLETED ]; do
  t=$(api 'localhost:8080/api/tasks/poll/rs_a?workerid=repro')
  [ -n "$t" ] && api -X POST -H 'Content-Type: application/json' \
    -d "$(echo "$t" | jq '{workflowInstanceId, taskId, status: "COMPLETED"}')" localhost:8080/api/tasks >/dev/null
  sleep 0.2
done
last=$(api "localhost:8080/api/workflow/$wf?includeTasks=true" | jq -r '.status + " " + .tasks[-1].taskId')
echo "workflow $wf: $last"
docker exec -d postgres psql -U conductor -d conductor -c \
  "BEGIN; SELECT 1 FROM task WHERE task_id = '${last#* }' FOR UPDATE; SELECT pg_sleep(30);"
sleep 1
docker exec -d conductor1 curl -s -X POST "localhost:8080/api/workflow/$wf/restart"
sleep 3
echo "during the restart: GET -> $(code localhost:8080/api/workflow/$wf)"
docker kill conductor1 >/dev/null; docker start conductor1 >/dev/null
until docker exec conductor1 curl -sf localhost:8080/health >/dev/null 2>&1; do sleep 2; done
sleep 35
echo "after the server restarted: GET -> $(code localhost:8080/api/workflow/$wf)"
echo "rows in Postgres for it: $(docker exec postgres psql -U conductor -d conductor -tAc "select count(*) from workflow where workflow_id='$wf'")"
