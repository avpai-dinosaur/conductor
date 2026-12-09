package org.conductoross.antithesis;

import static org.conductoross.antithesis.Workload.details;
import static org.conductoross.antithesis.Workload.isTerminal;
import static org.conductoross.antithesis.Workload.isTerminalTask;
import static org.conductoross.antithesis.Workload.log;

import com.antithesis.sdk.Assert;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.conductoross.antithesis.Model.Wf;

/**
 * Stops faults for good, waits for the servers, works every remaining task as a healthy worker
 * would, and checks what must hold once faults stop. Then it ends the timeline by exiting.
 */
final class Eventually {
    /** How long the servers get to come back, including restarted containers. */
    static final Duration RECOVERY = Duration.ofMinutes(5);
    /**
     * How long every workflow gets to finish once the servers are back. It covers a lock lease (60
     * s), the unack sweep (60 s), a response timeout (10 s) and a few sweeps of the decider queue.
     */
    static final Duration DRAIN = Duration.ofMinutes(4);

    private final Workload w;
    private final Model m;

    Eventually(Workload w) {
        this.w = w;
        this.m = w.m;
    }

    void run() {
        if (!w.eventuallyLock.tryLock()) {
            return; // another eventually is running; it ends the timeline
        }
        w.quiescing = true;
        log("eventually: stopping faults");
        stopFaults();

        boolean up = waitForServers(RECOVERY);
        Assert.always(up, "the servers serve requests again once faults stop", details("servers", w.servers));
        if (!up) {
            log("eventually: servers did not recover; ending the timeline");
            System.exit(0);
        }
        log("eventually: assertions start");

        discoverUnknownStarts();
        List<Wf> stuck = drain(DRAIN);
        // Known causes (antithesis/ISSUES.md, upstream #1839) report under their own variants, so
        // the main property catches the rest.
        List<String> noTasks = new ArrayList<>();
        List<String> joinStuck = new ArrayList<>();
        List<String> allCancelled = new ArrayList<>();
        List<String> reopened = new ArrayList<>();
        List<String> other = new ArrayList<>();
        for (Wf wf : stuck) {
            JsonNode last;
            String line;
            boolean wasReopened;
            synchronized (wf) {
                last = wf.lastRead;
                line = wf.id + " " + wf.type + " " + wf.lastStatus + " " + summary(wf.lastRead);
                wasReopened = wf.reopenSentAt != 0;
            }
            if (wasReopened) {
                reopened.add(line);
            } else if (last != null && (last.path("tasks").isEmpty() || waitsOnChildWithNoTasks(last))) {
                noTasks.add(line);
            } else if (last != null && hasJoinReady(last)) {
                joinStuck.add(line);
            } else if (last != null && allTasksFinished(last)) {
                allCancelled.add(line);
            } else {
                other.add(line);
            }
        }
        Assert.always(
                allCancelled.isEmpty(),
                "every workflow finishes once faults stop, with every task finished",
                details("stuck", allCancelled.size(), "sample", allCancelled.subList(0, Math.min(10, allCancelled.size()))));
        Assert.always(
                reopened.isEmpty(),
                "every workflow finishes once faults stop, after a retry or restart",
                details("stuck", reopened.size(), "sample", reopened.subList(0, Math.min(10, reopened.size()))));
        Assert.always(
                noTasks.isEmpty(),
                "every workflow finishes once faults stop, with no tasks scheduled",
                details("stuck", noTasks.size(), "sample", noTasks.subList(0, Math.min(10, noTasks.size()))));
        Assert.always(
                joinStuck.isEmpty(),
                "every workflow finishes once faults stop, with a JOIN whose branches all completed",
                details("stuck", joinStuck.size(), "sample", joinStuck.subList(0, Math.min(10, joinStuck.size()))));
        Assert.always(
                other.isEmpty(),
                "every workflow finishes once faults stop",
                details("stuck", other.size(), "sample", other.subList(0, Math.min(10, other.size()))));

        Map<String, String> finished = checkFinished();
        checkSubWorkflows();
        checkIndex(finished);
        log("eventually: ending the timeline");
        System.exit(0);
    }

    static void stopFaults() {
        String cmd = System.getenv("ANTITHESIS_STOP_FAULTS");
        if (cmd == null || cmd.isBlank()) {
            return;
        }
        try {
            Process p = new ProcessBuilder(cmd, "3600").inheritIO().start();
            p.waitFor(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            log("eventually: could not stop faults: " + e);
        }
    }

    /** Waits until every server answers a health check and a metadata read. */
    boolean waitForServers(Duration limit) {
        long deadline = System.nanoTime() + limit.toNanos();
        String last = "";
        while (System.nanoTime() < deadline) {
            List<String> down = new ArrayList<>();
            for (String s : w.servers) {
                Http.Resp h = Http.get(s + "/health");
                Http.Resp md = Http.get(s + "/api/metadata/taskdefs/aw_a");
                if (!h.ok() || !md.ok()) {
                    down.add(s + " health=" + h.status() + " metadata=" + md.status());
                }
            }
            if (down.isEmpty()) {
                return true;
            }
            String now = String.join(", ", down);
            if (!now.equals(last)) {
                log("eventually: waiting for " + now);
                last = now;
            }
            sleep(1000);
        }
        return false;
    }

    /** Finds the workflows that starts with an unknown outcome created. */
    void discoverUnknownStarts() {
        String srv = w.servers.get(0);
        for (Map.Entry<String, String> e : m.unknownStarts.entrySet()) {
            Http.Resp r = Http.get(srv + "/api/workflow/" + e.getValue() + "/correlated/" + e.getKey()
                    + "?includeClosed=true&includeTasks=false");
            JsonNode list = r.ok() ? r.json() : null;
            if (list != null && list.isArray()) {
                for (JsonNode wf : list) {
                    String id = wf.path("workflowId").asText();
                    if (!id.isEmpty()) {
                        Assert.sometimes(true, "a start with an unknown outcome created a workflow", null);
                        m.discover(id, e.getValue()); // skips workflows already forgotten
                    }
                }
            }
        }
    }

    /**
     * Works every task, signals every wait and resumes every paused workflow until every tracked
     * workflow has finished, or the time is up. Returns the workflows still unfinished.
     */
    List<Wf> drain(Duration limit) {
        long deadline = System.nanoTime() + limit.toNanos();
        List<Wf> live = liveWorkflows();
        int round = 0;
        while (System.nanoTime() < deadline) {
            String srv = w.servers.get(round++ % w.servers.size());
            // What the workers still hold: an update of a finished task is ignored.
            JsonNode held;
            while ((held = m.inHand.pollFirst()) != null) {
                w.sendUpdate(null, held, "COMPLETED", srv);
            }
            for (String type : Defs.TASK_TYPES) {
                Http.Resp r = Http.get(srv + "/api/tasks/poll/batch/" + type + "?workerid=driver&count=20&timeout=100");
                JsonNode tasks = r.ok() ? r.json() : null;
                if (tasks != null && tasks.isArray()) {
                    for (JsonNode t : tasks) {
                        w.onPolled(t);
                    }
                }
            }
            while ((held = m.inHand.pollFirst()) != null) {
                w.sendUpdate(null, held, "COMPLETED", srv);
            }
            live = new ArrayList<>();
            for (Wf wf : liveWorkflows()) {
                JsonNode read = w.readAndCheck(wf, srv);
                if (wf.forgotten) {
                    continue; // a discovered workflow that no longer exists
                }
                String status = read == null ? null : read.path("status").asText();
                if (read == null || !isTerminal(status)) {
                    live.add(wf);
                }
                if ("PAUSED".equals(status)) {
                    w.resume(wf, srv);
                }
                if (read != null && "RUNNING".equals(status) && hasOpenWait(read)) {
                    w.signal(wf, srv, true);
                }
            }
            if (live.isEmpty()) {
                return live;
            }
            sleep(1000);
        }
        return live;
    }

    List<Wf> liveWorkflows() {
        return m.snapshot().stream().filter(Wf::isLive).toList();
    }

    /**
     * Every task is finished although the workflow is RUNNING, e.g. a terminate that cancelled the
     * tasks but never saved the workflow.
     */
    static boolean allTasksFinished(JsonNode workflow) {
        JsonNode tasks = workflow.path("tasks");
        if (tasks.isEmpty()) {
            return false;
        }
        for (JsonNode t : tasks) {
            if (!isTerminalTask(t.path("status").asText())) {
                return false;
            }
        }
        return true;
    }

    /** An unfinished SUB_WORKFLOW task whose child is RUNNING with no tasks. */
    boolean waitsOnChildWithNoTasks(JsonNode workflow) {
        for (JsonNode t : workflow.path("tasks")) {
            if (t.path("taskType").asText().equals("SUB_WORKFLOW")
                    && !isTerminalTask(t.path("status").asText())
                    && t.hasNonNull("subWorkflowId")) {
                JsonNode child = Http.get(w.servers.get(0) + "/api/workflow/" + t.path("subWorkflowId").asText()
                                + "?includeTasks=true")
                        .json();
                if (child != null
                        && "RUNNING".equals(child.path("status").asText())
                        && child.path("tasks").isEmpty()) {
                    return true;
                }
            }
        }
        return false;
    }

    /** A JOIN still in progress although the latest attempt of every task it joins on completed. */
    static boolean hasJoinReady(JsonNode workflow) {
        java.util.Map<String, JsonNode> latest = new java.util.HashMap<>();
        for (JsonNode t : workflow.path("tasks")) {
            JsonNode prev = latest.get(t.path("referenceTaskName").asText());
            if (prev == null || t.path("seq").asInt() >= prev.path("seq").asInt()) {
                latest.put(t.path("referenceTaskName").asText(), t);
            }
        }
        for (JsonNode t : workflow.path("tasks")) {
            if (!t.path("taskType").asText().equals("JOIN") || isTerminalTask(t.path("status").asText())) {
                continue;
            }
            boolean ready = true;
            for (JsonNode on : t.path("workflowTask").path("joinOn")) {
                JsonNode branch = latest.get(on.asText());
                ready &= branch != null && branch.path("status").asText().equals("COMPLETED");
            }
            if (ready) {
                return true;
            }
        }
        return false;
    }

    static boolean hasOpenWait(JsonNode workflow) {
        for (JsonNode t : workflow.path("tasks")) {
            if (t.path("taskType").asText().equals("WAIT") && !isTerminalTask(t.path("status").asText())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Once faults stop and every workflow has finished, every task of every finished workflow is
     * finished. Returns the status of each finished workflow the driver didn't reopen.
     */
    Map<String, String> checkFinished() {
        String srv = w.servers.get(0);
        Map<String, String> finished = new java.util.LinkedHashMap<>();
        for (Wf wf : m.snapshot()) {
            JsonNode read = w.readAndCheck(wf, srv);
            if (read == null || !isTerminal(read.path("status").asText())) {
                continue;
            }
            synchronized (wf) {
                if (wf.reopenSentAt == 0) {
                    finished.put(wf.id, read.path("status").asText());
                }
            }
            List<String> open = new ArrayList<>();
            for (JsonNode t : read.path("tasks")) {
                if (!isTerminalTask(t.path("status").asText())) {
                    open.add(t.path("referenceTaskName").asText() + ":" + t.path("status").asText());
                }
            }
            var d = details("workflowId", wf.id, "type", wf.type, "status", read.path("status").asText(), "open", open);
            if (w.terminateTouched(wf, read)) {
                Assert.always(open.isEmpty(), "every task of a finished workflow is finished once faults stop, after a terminate", d);
            } else if (Workload.endedByDecider(read.path("status").asText())) {
                Assert.always(
                        open.isEmpty(),
                        "every task of a finished workflow is finished once faults stop, after it failed or timed out",
                        d);
            } else {
                Assert.always(open.isEmpty(), "every task of a finished workflow is finished once faults stop", d);
            }
        }
        return finished;
    }

    /**
     * The search index agrees with the execution store about every finished workflow, once faults
     * stop. Nothing changes these workflows any more, so the index has had every write it will get;
     * the check retries briefly in case indexing is asynchronous.
     */
    void checkIndex(Map<String, String> finished) {
        if (finished.isEmpty()) {
            return;
        }
        String srv = w.servers.get(0);
        List<String> ids = new ArrayList<>(finished.keySet());
        Map<String, String> indexed = new java.util.HashMap<>();
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        List<String> mismatches;
        do {
            for (int i = 0; i < ids.size(); i += 50) {
                List<String> chunk = ids.subList(i, Math.min(ids.size(), i + 50));
                String query = java.net.URLEncoder.encode(
                        "workflowId IN (" + String.join(",", chunk) + ")", java.nio.charset.StandardCharsets.UTF_8);
                Http.Resp r = Http.get(srv + "/api/workflow/search?start=0&size=100&query=" + query);
                JsonNode results = r.ok() && r.json() != null ? r.json().path("results") : null;
                if (results != null) {
                    for (JsonNode s : results) {
                        indexed.put(s.path("workflowId").asText(), s.path("status").asText());
                    }
                }
            }
            mismatches = new ArrayList<>();
            for (String id : ids) {
                String got = indexed.get(id);
                if (!finished.get(id).equals(got)) {
                    mismatches.add(id + " store=" + finished.get(id) + " index=" + got);
                }
            }
            if (mismatches.isEmpty()) {
                break;
            }
            sleep(2000);
        } while (System.nanoTime() < deadline);
        Assert.always(
                mismatches.isEmpty(),
                "the search index agrees with the store once faults stop",
                details("checked", ids.size(), "mismatches", mismatches.size(),
                        "sample", mismatches.subList(0, Math.min(10, mismatches.size()))));
    }

    /**
     * Every child workflow of an aw_sub parent is the child of one of the parent's SUB_WORKFLOW
     * tasks: a launch that was retried never leaves a second, orphaned child running.
     */
    void checkSubWorkflows() {
        String srv = w.servers.get(0);
        for (Wf wf : m.snapshot()) {
            if (!wf.type.equals("aw_sub") || wf.discovered || wf.reopenable || wf.correlationId == null) {
                continue;
            }
            JsonNode parent = Http.get(srv + "/api/workflow/" + wf.id + "?includeTasks=true").json();
            Http.Resp r = Http.get(srv + "/api/workflow/aw_linear/correlated/" + wf.correlationId
                    + "?includeClosed=true&includeTasks=false");
            JsonNode children = r.ok() ? r.json() : null;
            if (parent == null || children == null || !children.isArray()) {
                continue;
            }
            Set<String> attached = new HashSet<>();
            for (JsonNode t : parent.path("tasks")) {
                if (t.path("taskType").asText().equals("SUB_WORKFLOW") && t.hasNonNull("subWorkflowId")) {
                    attached.add(t.path("subWorkflowId").asText());
                }
            }
            List<String> orphans = new ArrayList<>();
            for (JsonNode c : children) {
                String id = c.path("workflowId").asText();
                if (!attached.contains(id)) {
                    orphans.add(id + ":" + c.path("status").asText());
                }
            }
            var d = details("parent", wf.id, "attached", attached, "orphans", orphans);
            if (w.terminateTouched(wf, parent)) {
                Assert.always(orphans.isEmpty(), "every sub-workflow belongs to a sub-workflow task of its parent, after a terminate", d);
            } else {
                Assert.always(orphans.isEmpty(), "every sub-workflow belongs to a sub-workflow task of its parent", d);
            }
        }
    }

    static String summary(JsonNode workflow) {
        if (workflow == null) {
            return "(never read)";
        }
        StringBuilder sb = new StringBuilder("[");
        for (JsonNode t : workflow.path("tasks")) {
            sb.append(t.path("referenceTaskName").asText())
                    .append('#')
                    .append(t.path("retryCount").asInt())
                    .append('=')
                    .append(t.path("status").asText())
                    .append(' ');
        }
        return sb.append(']').toString();
    }

    static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
