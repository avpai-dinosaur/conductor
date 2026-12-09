#!/bin/bash
# Simulates a server that died between its poll_data UPDATE and COMMIT (its Postgres backend stays
# "idle in transaction" holding the row lock), then shows that every poll of that task type, on
# any server, blocks behind it, until the connection pool is exhausted and unrelated requests fail.
#   polldata_lock.sh  (containers conductor1 and postgres, e.g. from run.sh)
set -u
C="docker exec conductor1 curl -s -o /dev/null -w %{http_code}"
docker exec conductor1 curl -s -X POST -H 'Content-Type: application/json' localhost:8080/api/metadata/taskdefs \
  -d '[{"name":"lock_a","timeoutSeconds":300,"responseTimeoutSeconds":60,"ownerEmail":"repro@example.com"}]'
echo "first poll (creates the poll_data row): $($C 'localhost:8080/api/tasks/poll/lock_a?workerid=w')"
# The "dead server": a transaction that updated the row and never commits.
docker exec -d postgres psql -U conductor -d conductor -c \
  "BEGIN; UPDATE poll_data SET modified_on = now() WHERE queue_name = 'lock_a'; SELECT pg_sleep(600);"
sleep 2
echo "poll with a 10s client timeout: $($C --max-time 10 'localhost:8080/api/tasks/poll/lock_a?workerid=w') (000 = no answer)"
for i in $(seq 1 12); do $C --max-time 60 'localhost:8080/api/tasks/poll/lock_a?workerid=w' >/dev/null & done
sleep 8
echo "unrelated request while polls are blocked, GET /api/metadata/taskdefs/lock_a: $($C --max-time 20 localhost:8080/api/metadata/taskdefs/lock_a)"
echo "GET /api/workflow/running/x: $($C --max-time 20 localhost:8080/api/workflow/running/x)"
docker exec postgres psql -U conductor -d conductor -tAc \
  "select count(*) from pg_stat_activity where wait_event_type = 'Lock' and query like 'UPDATE poll_data%'" \
  | sed 's/^/backends waiting on the poll_data row lock: /'
