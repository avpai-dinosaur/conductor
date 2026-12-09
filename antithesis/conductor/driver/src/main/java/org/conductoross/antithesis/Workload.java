package org.conductoross.antithesis;

import static dev.hegel.Generators.booleans;
import static dev.hegel.Generators.integers;
import static dev.hegel.Generators.sampledFrom;

import com.antithesis.sdk.Assert;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.hegel.Rule;
import dev.hegel.TestCase;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import org.conductoross.antithesis.Model.TaskRec;
import org.conductoross.antithesis.Model.ValueRec;
import org.conductoross.antithesis.Model.Wf;

/**
 * The workload's state machine. Each rule is one client or worker action against one of the
 * servers, drawn at random; reads check what they see against the model.
 */
public final class Workload {
    /** Starting stops once this many workflows are unfinished, so workers keep up. */
    static final int MAX_LIVE = 40;
    /** Finished workflows are forgotten beyond this many tracked ones, to bound memory. */
    static final int MAX_TRACKED = 300;
    /** Tasks the workers hold beyond this many are abandoned (left to time out). */
    static final int MAX_IN_HAND = 100;

    static final JsonNodeFactory F = JsonNodeFactory.instance;

    final List<String> servers;
    final Model m = new Model();

    /** Set once an eventually starts: every other rule then returns at once. */
    volatile boolean quiescing;

    final ReentrantLock eventuallyLock = new ReentrantLock();
    final double eventuallyProbability;
    final boolean eventuallyDisabled;

    Workload(List<String> servers, double eventuallyProbability, boolean eventuallyDisabled) {
        this.servers = servers;
        this.eventuallyProbability = eventuallyProbability;
        this.eventuallyDisabled = eventuallyDisabled;
    }

    // ---------------------------------------------------------------------------------------------
    // Helpers

    static boolean isTerminal(String workflowStatus) {
        return workflowStatus != null
                && switch (workflowStatus) {
                    case "COMPLETED", "FAILED", "TIMED_OUT", "TERMINATED" -> true;
                    default -> false;
                };
    }

    static boolean isTerminalTask(String taskStatus) {
        return taskStatus != null
                && switch (taskStatus) {
                    case "CANCELED", "FAILED", "FAILED_WITH_TERMINAL_ERROR", "COMPLETED",
                            "COMPLETED_WITH_ERRORS", "TIMED_OUT", "SKIPPED" -> true;
                    default -> false;
                };
    }

    static void log(String msg) {
        System.out.println("[driver] " + msg);
        System.out.flush();
    }

    static ObjectNode details(Object... kv) {
        ObjectNode n = F.objectNode();
        for (int i = 0; i + 1 < kv.length; i += 2) {
            Object v = kv[i + 1];
            String k = String.valueOf(kv[i]);
            if (v == null) {
                n.putNull(k);
            } else if (v instanceof JsonNode j) {
                n.set(k, j);
            } else if (v instanceof Number num) {
                n.put(k, num.longValue());
            } else if (v instanceof Boolean b) {
                n.put(k, b);
            } else if (v instanceof Iterable<?> it) {
                ArrayNode a = n.putArray(k);
                it.forEach(x -> a.add(String.valueOf(x)));
            } else {
                n.put(k, String.valueOf(v));
            }
        }
        return n;
    }

    String server(TestCase tc) {
        return servers.get(tc.draw(integers().min(0).max(servers.size() - 1)));
    }

    String otherServer(String srv) {
        for (String s : servers) {
            if (!s.equals(srv)) {
                return s;
            }
        }
        return srv;
    }

    /** Picks a tracked workflow, preferring unfinished ones. */
    Wf pickWorkflow(TestCase tc, boolean preferLive) {
        List<Wf> all = m.snapshot();
        if (all.isEmpty()) {
            return null;
        }
        if (preferLive && tc.draw(booleans(0.8))) {
            List<Wf> live = all.stream().filter(Wf::isLive).toList();
            if (!live.isEmpty()) {
                return live.get(tc.draw(integers().min(0).max(live.size() - 1)));
            }
        }
        return all.get(tc.draw(integers().min(0).max(all.size() - 1)));
    }

    /**
     * Whether the driver ever sent a terminate for this workflow or for its parent. A known issue
     * (antithesis/ISSUES.md: terminate acts on a snapshot read before the workflow lock) breaks
     * several properties for such workflows, so they report under separate "after a terminate"
     * properties, leaving the main ones to catch other causes.
     */
    boolean terminateTouched(Wf wf, JsonNode w) {
        synchronized (wf) {
            if (wf.terminateSentAt != 0) {
                return true;
            }
        }
        String parentId = w == null ? null : w.path("parentWorkflowId").asText(null);
        Wf parent = parentId == null ? null : m.workflows.get(parentId);
        if (parent != null) {
            synchronized (parent) {
                if (parent.terminateSentAt != 0) {
                    return true;
                }
            }
        }
        if (w != null) {
            for (JsonNode t : w.path("tasks")) {
                Wf child = t.hasNonNull("subWorkflowId") ? m.workflows.get(t.path("subWorkflowId").asText()) : null;
                if (child != null) {
                    synchronized (child) {
                        if (child.terminateSentAt != 0) {
                            return true;
                        }
                    }
                }
            }
        }
        return false;
    }

    /**
     * Which variant of a property a workflow reports under: known issues (antithesis/ISSUES.md)
     * break several properties for workflows the driver retried, restarted or terminated, so those
     * report separately and the main properties catch other causes.
     */
    enum Variant {
        MAIN,
        REOPENED,
        TERMINATED
    }

    Variant variant(Wf wf, JsonNode w) {
        synchronized (wf) {
            if (wf.reopenSentAt != 0) {
                return Variant.REOPENED;
            }
        }
        return terminateTouched(wf, w) ? Variant.TERMINATED : Variant.MAIN;
    }

    /** Runs a rule body, turning an unexpected exception into a failed assertion. */
    void guarded(String rule, Runnable body) {
        if (quiescing) {
            // An eventually runs on another thread (locally, outside the state machine): don't spin.
            Eventually.sleep(50);
            return;
        }
        try {
            body.run();
        } catch (RuntimeException e) {
            log("rule " + rule + " threw " + e);
            Assert.unreachable(
                    "the driver's rules raise no unexpected exception",
                    details("rule", rule, "exception", String.valueOf(e)));
        }
    }

    /** Forgets the oldest finished workflows once too many are tracked. */
    void prune() {
        if (m.workflows.size() <= MAX_TRACKED) {
            return;
        }
        List<Wf> done = m.snapshot().stream()
                .filter(w -> {
                    synchronized (w) {
                        return w.terminalStatus != null && !w.reopenable;
                    }
                })
                .sorted(Comparator.comparingLong(w -> {
                    synchronized (w) {
                        return w.terminalSeenAt;
                    }
                }))
                .toList();
        int excess = m.workflows.size() - (MAX_TRACKED - 50);
        for (int i = 0; i < Math.min(excess, done.size()); i++) {
            m.forget(done.get(i));
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Rules

    @Rule(weight = 3)
    public void startWorkflow(TestCase tc) {
        guarded("startWorkflow", () -> {
            prune();
            long live = m.workflows.values().stream().filter(Wf::isLive).count();
            if (live >= MAX_LIVE) {
                return;
            }
            String type = tc.draw(sampledFrom(Defs.WORKFLOW_TYPES));
            int n = type.equals("aw_loop") ? tc.draw(integers().min(1).max(3)) : 0;
            boolean reopenable = tc.draw(booleans(0.25));
            boolean viaRequest = tc.draw(booleans());
            String srv = server(tc);
            String corr = "c" + m.nextCorrelation.getAndIncrement();
            Map<String, Object> input = Map.of("n", n);
            Http.Resp r;
            if (viaRequest) {
                Map<String, Object> req = new LinkedHashMap<>();
                req.put("name", type);
                req.put("version", 1);
                req.put("correlationId", corr);
                req.put("input", input);
                req.put("priority", tc.draw(integers().min(0).max(2)));
                r = Http.post(srv + "/api/workflow", req);
            } else {
                r = Http.post(srv + "/api/workflow/" + type + "?version=1&correlationId=" + corr, input);
            }
            if (r.ok() && r.body() != null && !r.body().isBlank()) {
                String id = r.body().trim();
                Wf wf = new Wf(id, type, corr, n, reopenable, Model.now(), false);
                m.workflows.merge(id, wf, (old, neu) -> {
                    neu.taskIds.addAll(old.taskIds);
                    neu.values.addAll(old.values);
                    return neu;
                });
                Assert.sometimes(true, "a workflow start is acknowledged", details("type", type));
            } else if (r.unknown()) {
                m.unknownStarts.put(corr, type);
                Assert.sometimes(true, "a workflow start has an unknown outcome", details("resp", r.brief()));
            } else {
                log("start " + type + " refused: " + r.brief());
            }
        });
    }

    @Rule(weight = 4)
    public void poll(TestCase tc) {
        guarded("poll", () -> {
            String type = tc.draw(sampledFrom(Defs.TASK_TYPES));
            String srv = server(tc);
            boolean batch = tc.draw(booleans());
            List<JsonNode> got = new ArrayList<>();
            if (batch) {
                int count = tc.draw(integers().min(1).max(3));
                int timeout = tc.draw(integers().min(0).max(200));
                Http.Resp r = Http.get(srv + "/api/tasks/poll/batch/" + type + "?workerid=driver&count=" + count
                        + "&timeout=" + timeout);
                JsonNode j = r.ok() ? r.json() : null;
                if (j != null && j.isArray()) {
                    j.forEach(got::add);
                }
            } else {
                Http.Resp r = Http.get(srv + "/api/tasks/poll/" + type + "?workerid=driver");
                JsonNode j = r.status() == 200 ? r.json() : null;
                if (j != null && j.has("taskId")) {
                    got.add(j);
                }
            }
            got.forEach(this::onPolled);
        });
    }

    /** Records a task a poll handed out, and puts it in the workers' hands. */
    void onPolled(JsonNode task) {
        String taskId = task.path("taskId").asText();
        String wfId = task.path("workflowInstanceId").asText();
        String ref = task.path("referenceTaskName").asText();
        if (taskId.isEmpty() || wfId.isEmpty()) {
            return;
        }
        if (!m.workflows.containsKey(wfId)) {
            m.discover(wfId, task.path("workflowType").asText());
        }
        TaskRec rec = m.task(taskId, wfId, ref);
        int polls;
        synchronized (rec) {
            polls = ++rec.polls;
        }
        Assert.sometimes(polls > 1, "a task is handed out more than once", details("taskId", taskId, "polls", polls));
        Assert.always(
                "IN_PROGRESS".equals(task.path("status").asText()),
                "a polled task is handed out in progress",
                details("taskId", taskId, "workflowId", wfId, "status", task.path("status").asText()));
        m.inHand.addLast(task);
        while (m.inHand.size() > MAX_IN_HAND) {
            m.inHand.pollFirst();
        }
    }

    @Rule(weight = 4)
    public void updateTask(TestCase tc) {
        guarded("updateTask", () -> {
            JsonNode task = tc.draw(booleans()) ? m.inHand.pollFirst() : m.inHand.pollLast();
            if (task == null) {
                return;
            }
            int action = tc.draw(integers().min(0).max(99));
            if (action >= 97) {
                m.inHand.addLast(task); // keep holding it
                return;
            }
            if (action >= 94) {
                return; // abandon it, as a crashed worker would
            }
            String status = action < 80 ? "COMPLETED"
                    : action < 86 ? "FAILED"
                    : action < 92 ? "IN_PROGRESS"
                    : "FAILED_WITH_TERMINAL_ERROR";
            sendUpdate(tc, task, status, server(tc));
        });
    }

    /** Sends one task update, records it in the model, and sometimes sends it again. */
    void sendUpdate(TestCase tc, JsonNode task, String status, String srv) {
        String taskId = task.path("taskId").asText();
        String wfId = task.path("workflowInstanceId").asText();
        String ref = task.path("referenceTaskName").asText();
        TaskRec rec = m.task(taskId, wfId, ref);

        ObjectNode result = F.objectNode();
        result.put("workflowInstanceId", wfId);
        result.put("taskId", taskId);
        result.put("status", status);
        result.put("workerId", "driver");
        ObjectNode out = result.putObject("outputData");
        if (status.equals("COMPLETED")) {
            out.put("v", m.newValue(wfId, ref, taskId));
        } else if (status.equals("IN_PROGRESS")) {
            int callback = tc == null ? 0 : tc.draw(integers().min(0).max(2));
            result.put("callbackAfterSeconds", callback);
            out.put("progress", true);
        } else {
            result.put("reasonForIncompletion", "driver chose " + status);
        }

        boolean v2 = tc != null && tc.draw(booleans(0.3));
        int sends = tc != null && tc.draw(booleans(0.1)) ? 2 : 1;
        for (int i = 0; i < sends; i++) {
            String target = i == 0 ? srv : otherServer(srv);
            Http.Resp r = Http.post(target + (v2 ? "/api/tasks/update-v2" : "/api/tasks"), result);
            if (r.ok() && status.equals("COMPLETED")) {
                synchronized (rec) {
                    if (rec.completeAckAt == 0) {
                        rec.completeAckAt = Model.now();
                    }
                }
            }
            if (tc != null) {
                Assert.sometimes(r.ok(), "a task update is acknowledged", details("status", status));
                Assert.sometimes(i == 1 && r.ok(), "a duplicate task update is acknowledged", null);
            }
            if (v2 && r.status() == 200) {
                JsonNode next = r.json();
                if (next != null && next.has("taskId")) {
                    Assert.sometimes(true, "update-v2 hands back the next task", null);
                    onPolled(next);
                }
            }
        }
    }

    @Rule(weight = 4)
    public void readWorkflow(TestCase tc) {
        guarded("readWorkflow", () -> {
            Wf wf = pickWorkflow(tc, true);
            if (wf != null) {
                readAndCheck(wf, server(tc));
            }
        });
    }

    @Rule(weight = 2)
    public void signalWait(TestCase tc) {
        guarded("signalWait", () -> {
            List<Wf> waiting = m.snapshot().stream()
                    .filter(w -> w.type.equals("aw_wait") && w.isLive())
                    .toList();
            if (waiting.isEmpty()) {
                return;
            }
            Wf wf = waiting.get(tc.draw(integers().min(0).max(waiting.size() - 1)));
            signal(wf, server(tc), tc.draw(booleans()));
        });
    }

    void signal(Wf wf, String srv, boolean byRef) {
        long v = m.newValue(wf.id, "w", null);
        Map<String, Object> body = Map.of("sig", v);
        Http.Resp r = byRef
                ? Http.post(srv + "/api/tasks/" + wf.id + "/w/COMPLETED?workerid=driver", body)
                : Http.post(srv + "/api/tasks/" + wf.id + "/COMPLETED/signal", body);
        Assert.sometimes(r.ok(), "a wait task is signalled", details("byRef", byRef));
    }

    @Rule
    public void terminate(TestCase tc) {
        guarded("terminate", () -> {
            Wf wf = pickWorkflow(tc, true);
            if (wf == null) {
                return;
            }
            String srv = server(tc);
            long sent = Model.now();
            boolean sawCompleted;
            synchronized (wf) {
                // Only the first terminate: once one was sent, a later one may find the workflow
                // TERMINATED by it, and returns 200 for that, as it should.
                sawCompleted = !wf.reopenable
                        && wf.terminateSentAt == 0
                        && "COMPLETED".equals(wf.terminalStatus)
                        && wf.terminalSeenAt < sent;
                if (wf.terminateSentAt == 0) {
                    wf.terminateSentAt = sent;
                }
            }
            Http.Resp r = Http.delete(srv + "/api/workflow/" + wf.id + "?reason=driver");
            if (r.ok()) {
                Assert.always(
                        !sawCompleted,
                        "terminating a completed workflow is refused",
                        details("workflowId", wf.id, "type", wf.type));
                synchronized (wf) {
                    if (wf.terminateAckAt == 0) {
                        wf.terminateAckAt = Model.now();
                    }
                }
                Assert.sometimes(true, "a terminate is acknowledged", null);
            }
        });
    }

    @Rule
    public void pauseOrResume(TestCase tc) {
        guarded("pauseOrResume", () -> {
            Wf wf = pickWorkflow(tc, true);
            if (wf == null) {
                return;
            }
            String srv = server(tc);
            if (tc.draw(booleans())) {
                long sent = Model.now();
                Http.Resp r = Http.put(srv + "/api/workflow/" + wf.id + "/pause", null);
                if (r.ok()) {
                    synchronized (wf) {
                        if (sent > wf.pauseSentAt) {
                            wf.pauseSentAt = sent;
                            wf.pauseAckAt = Model.now();
                        }
                    }
                    Assert.sometimes(true, "a pause is acknowledged", null);
                }
            } else {
                resume(wf, srv);
            }
        });
    }

    void resume(Wf wf, String srv) {
        synchronized (wf) {
            wf.resumesUnresolved++;
        }
        Http.Resp r = Http.put(srv + "/api/workflow/" + wf.id + "/resume", null);
        if (!r.unknown()) {
            synchronized (wf) {
                wf.resumesUnresolved--;
                wf.lastResumeEnd = Math.max(wf.lastResumeEnd, Model.now());
            }
        }
        Assert.sometimes(r.ok(), "a resume is acknowledged", null);
    }

    @Rule
    public void reopen(TestCase tc) {
        guarded("reopen", () -> {
            List<Wf> done = m.snapshot().stream()
                    .filter(w -> w.reopenable && !w.isLive())
                    .toList();
            if (done.isEmpty()) {
                return;
            }
            Wf wf = done.get(tc.draw(integers().min(0).max(done.size() - 1)));
            String srv = server(tc);
            synchronized (wf) {
                // Concurrent retries of one workflow are a known issue (antithesis/ISSUES.md).
                if (wf.reopening) {
                    return;
                }
                wf.reopening = true;
                wf.reopenSentAt = Model.now();
                wf.terminalStatus = null;
                wf.terminalSeenAt = 0;
            }
            String op = tc.draw(sampledFrom(List.of("retry", "restart", "rerun")));
            Http.Resp r;
            if (op.equals("rerun")) {
                // Rerun from one of the tasks of the last read, or from the start without one.
                JsonNode last;
                synchronized (wf) {
                    last = wf.lastRead;
                }
                List<String> taskIds = new ArrayList<>();
                if (last != null) {
                    last.path("tasks").forEach(t -> taskIds.add(t.path("taskId").asText()));
                }
                Map<String, Object> req = new LinkedHashMap<>();
                req.put("reRunFromWorkflowId", wf.id);
                if (!taskIds.isEmpty() && tc.draw(booleans(0.8))) {
                    req.put("reRunFromTaskId", taskIds.get(tc.draw(integers().min(0).max(taskIds.size() - 1))));
                }
                r = Http.post(srv + "/api/workflow/" + wf.id + "/rerun", req);
            } else {
                r = Http.post(srv + "/api/workflow/" + wf.id + "/" + op, null);
            }
            boolean retry = op.equals("retry");
            synchronized (wf) {
                if (r.ok()) {
                    wf.lastStatus = "RUNNING";
                }
                // An unknown outcome may still take effect: keep the workflow from another reopen.
                wf.reopening = r.unknown();
            }
            Assert.sometimes(r.ok(), "a finished workflow is reopened", details("op", op, "retry", retry));
            Assert.sometimes(r.ok() && op.equals("rerun"), "a finished workflow is rerun", null);
        });
    }

    @Rule
    public void decide(TestCase tc) {
        guarded("decide", () -> {
            Wf wf = pickWorkflow(tc, true);
            if (wf != null) {
                Http.put(server(tc) + "/api/workflow/decide/" + wf.id, null);
            }
        });
    }

    @Rule(weight = 0.5)
    public void requeueSweep(TestCase tc) {
        guarded("requeueSweep", () -> {
            Wf wf = pickWorkflow(tc, true);
            if (wf != null) {
                Http.post(server(tc) + "/api/admin/sweep/requeue/" + wf.id, null);
            }
        });
    }

    @Rule
    public void eventually(TestCase tc) {
        if (eventuallyDisabled || quiescing) {
            return;
        }
        if (tc.draw(booleans(eventuallyProbability))) {
            new Eventually(this).run();
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Reads and their checks

    /** Reads a workflow with its tasks and checks it against the model. Returns the workflow read. */
    JsonNode readAndCheck(Wf wf, String srv) {
        long t0 = Model.now();
        Http.Resp r = Http.get(srv + "/api/workflow/" + wf.id + "?includeTasks=true");
        long t1 = Model.now();
        if (r.status() == 404) {
            if (wf.discovered) {
                // Found through a polled task, not an acknowledged start: a start that failed
                // after creating the workflow removes it again, and its first task may already
                // have been handed out.
                Assert.sometimes(
                        true,
                        "a worker was handed a task of a workflow that no longer exists",
                        details("workflowId", wf.id, "type", wf.type));
                m.forget(wf);
                return null;
            }
        }
        if (r.ok() || r.status() == 404) {
            ObjectNode d = details("workflowId", wf.id, "type", wf.type, "resp", r.ok() ? "200" : r.brief());
            boolean reopened;
            synchronized (wf) {
                reopened = wf.reopenSentAt != 0;
            }
            // A restart deletes and re-creates the workflow (antithesis/ISSUES.md).
            if (reopened) {
                Assert.always(r.ok(), "an acknowledged workflow is never lost, after a retry or restart", d);
            } else {
                Assert.always(r.ok(), "an acknowledged workflow is never lost", d);
            }
        }
        JsonNode w = r.ok() ? r.json() : null;
        if (w == null || !w.has("status")) {
            return null;
        }
        checkWorkflow(wf, w, t0, t1);
        return w;
    }

    void checkWorkflow(Wf wf, JsonNode w, long t0, long t1) {
        String status = w.path("status").asText();
        String type = w.path("workflowName").asText(wf.type);
        boolean terminated = terminateTouched(wf, w);
        synchronized (wf) {
            if (!wf.reopenable && wf.terminalStatus != null && t0 > wf.terminalSeenAt) {
                ObjectNode d = details("workflowId", wf.id, "type", type, "first", wf.terminalStatus, "now", status);
                if (terminated) {
                    Assert.always(
                            status.equals(wf.terminalStatus),
                            "a finished workflow's status never changes, after a terminate",
                            d);
                } else {
                    Assert.always(status.equals(wf.terminalStatus), "a finished workflow's status never changes", d);
                }
            }
            if (wf.terminateAckAt != 0 && t0 > wf.terminateAckAt && wf.reopenSentAt == 0) {
                Assert.always(
                        status.equals("TERMINATED"),
                        "a terminated workflow stays terminated",
                        details("workflowId", wf.id, "type", type, "status", status));
            }
            if (wf.pauseHolds(t0)) {
                // Terminating is the one way out besides resuming, and it can come from a parent.
                Assert.always(
                        status.equals("PAUSED") || status.equals("TERMINATED"),
                        "a paused workflow stays paused until resumed",
                        details("workflowId", wf.id, "type", type, "status", status));
            }
            if (isTerminal(status) && (wf.terminalStatus == null || wf.reopenable)) {
                wf.terminalStatus = status;
                wf.terminalSeenAt = t1;
            }
            if (t1 > wf.lastReadEnd) {
                wf.lastReadEnd = t1;
                wf.lastStatus = status;
                wf.lastRead = w;
            }
        }
        Assert.sometimes(status.equals("PAUSED"), "a workflow is seen paused", null);
        Assert.sometimes(status.equals("FAILED"), "a workflow is seen failed", null);
        Assert.sometimes(status.equals("TERMINATED"), "a workflow is seen terminated", null);
        Assert.sometimes(status.equals("COMPLETED"), "a workflow is seen completed", details("type", type));

        boolean reopened;
        synchronized (wf) {
            reopened = wf.reopenSentAt != 0;
        }
        JsonNode tasks = w.path("tasks");
        Map<String, JsonNode> latest = new HashMap<>();
        Set<String> keys = new HashSet<>();
        List<String> dups = new ArrayList<>();
        for (JsonNode t : tasks) {
            String ref = t.path("referenceTaskName").asText();
            int retry = t.path("retryCount").asInt();
            String key = ref + "#" + retry;
            if (!keys.add(key)) {
                dups.add(key + ":" + t.path("taskId").asText());
            }
            JsonNode prev = latest.get(ref);
            // Ties: Conductor keeps the last of equal seqs (PostgresExecutionDAO sorts stably).
            if (prev == null || t.path("seq").asInt() >= prev.path("seq").asInt()) {
                latest.put(ref, t);
            }
            checkTask(wf, t, t0, t1, reopened, terminated, status);
        }
        Variant variant = variant(wf, w);
        ObjectNode dd = details("workflowId", wf.id, "type", type, "duplicates", dups);
        switch (variant) {
            case REOPENED -> Assert.always(
                    dups.isEmpty(), "a workflow never schedules the same task twice, after a retry or restart", dd);
            case TERMINATED -> Assert.always(
                    dups.isEmpty(), "a workflow never schedules the same task twice, after a terminate", dd);
            default -> Assert.always(dups.isEmpty(), "a workflow never schedules the same task twice", dd);
        }
        Assert.sometimes(
                latest.values().stream().anyMatch(t -> t.path("retryCount").asInt() > 0),
                "a workflow retries a task",
                details("type", type));

        checkOrder(wf, type, latest, variant);
        checkJoin(wf, type, tasks, latest, variant);
        if (status.equals("COMPLETED")) {
            checkOutput(wf, type, w, latest, variant);
        }
        if (isTerminal(status)) {
            // Every path that ends a workflow finishes its tasks before it saves the workflow.
            List<String> open = new ArrayList<>();
            for (JsonNode t : tasks) {
                if (!isTerminalTask(t.path("status").asText())) {
                    open.add(t.path("referenceTaskName").asText() + ":" + t.path("status").asText());
                }
            }
            ObjectNode d = details("workflowId", wf.id, "type", type, "status", status, "open", open);
            if (variant == Variant.REOPENED) {
                Assert.always(
                        open.isEmpty(), "every task of a finished workflow is finished, after a retry or restart", d);
            } else if (terminated) {
                Assert.always(open.isEmpty(), "every task of a finished workflow is finished, after a terminate", d);
            } else if (endedByDecider(status)) {
                Assert.always(
                        open.isEmpty(), "every task of a finished workflow is finished, after it failed or timed out", d);
            } else {
                Assert.always(open.isEmpty(), "every task of a finished workflow is finished", d);
            }
        }
    }

    /**
     * A workflow the decider ended FAILED or TIMED_OUT can keep a task the same decide timed out
     * in memory (antithesis/ISSUES.md), so those report under a separate variant.
     */
    static boolean endedByDecider(String workflowStatus) {
        return "FAILED".equals(workflowStatus) || "TIMED_OUT".equals(workflowStatus);
    }

    void checkTask(
            Wf wf, JsonNode t, long t0, long t1, boolean reopened, boolean terminated, String workflowStatus) {
        String taskId = t.path("taskId").asText();
        String ref = t.path("referenceTaskName").asText();
        String status = t.path("status").asText();
        String taskType = t.path("taskType").asText();
        TaskRec rec = m.task(taskId, wf.id, ref);
        JsonNode value = valueOf(t);
        synchronized (rec) {
            if (!reopened && rec.completeAckAt != 0 && t0 > rec.completeAckAt) {
                ObjectNode d = details("workflowId", wf.id, "taskId", taskId, "ref", ref, "status", status);
                if (terminated) {
                    Assert.always(
                            isTerminalTask(status), "an acknowledged task completion is never undone, after a terminate", d);
                } else if (endedByDecider(workflowStatus)) {
                    Assert.always(
                            isTerminalTask(status),
                            "an acknowledged task completion is never undone, after the workflow failed or timed out",
                            d);
                } else {
                    Assert.always(isTerminalTask(status), "an acknowledged task completion is never undone", d);
                }
            }
            if (!reopened && rec.seenCompletedAt != 0 && t0 > rec.seenCompletedAt) {
                boolean kept = status.equals("COMPLETED") && Objects.equals(value, rec.seenCompletedValue);
                ObjectNode d = details("workflowId", wf.id, "taskId", taskId, "ref", ref, "status", status,
                        "first", rec.seenCompletedValue, "now", value);
                if (terminated) {
                    Assert.always(kept, "a completed task stays completed, after a terminate", d);
                } else if (status.equals("TIMED_OUT")) {
                    // A decide's response timeout can overwrite a worker's completion (ISSUES.md).
                    Assert.always(kept, "a completed task stays completed, after a response timeout", d);
                } else {
                    Assert.always(kept, "a completed task stays completed", d);
                }
            }
            if (status.equals("COMPLETED") && rec.seenCompletedAt == 0) {
                rec.seenCompletedAt = t1;
                rec.seenCompletedValue = value;
            }
        }
        if (status.equals("COMPLETED") && (Defs.TASK_TYPES.contains(taskType) || taskType.equals("WAIT"))) {
            ValueRec vr = value != null && value.canConvertToLong() ? m.values.get(value.asLong()) : null;
            // A forgotten workflow's values are forgotten too, so its tasks can't be judged.
            if (!wf.forgotten) {
                Assert.always(
                        vr != null
                                && vr.workflowId().equals(wf.id)
                                && vr.ref().equals(ref)
                                && (vr.taskId() == null || vr.taskId().equals(taskId)),
                        "a completed task carries an output its worker sent for it",
                        details("workflowId", wf.id, "taskId", taskId, "ref", ref, "value", value,
                                "sentFor", vr == null ? "never sent for a tracked workflow" : vr.toString()));
            }
        }
    }

    /** The value a worker or signal put in a task's output. */
    static JsonNode valueOf(JsonNode task) {
        JsonNode out = task.path("outputData");
        if (out.has("v")) {
            return out.get("v");
        }
        if (out.has("sig")) {
            return out.get("sig");
        }
        return null;
    }

    static boolean completed(JsonNode task) {
        return task != null && task.path("status").asText().equals("COMPLETED");
    }

    /** A task is scheduled only once the task before it in the definition has completed. */
    void checkOrder(Wf wf, String type, Map<String, JsonNode> latest, Variant variant) {
        List<String> problems = new ArrayList<>();
        Map<String, String> after = switch (type) {
            case "aw_linear" -> Map.of("inl", "t1", "t2", "inl");
            case "aw_fork" -> Map.of("t3", "join");
            case "aw_sub" -> Map.of("t4", "sub");
            case "aw_wait" -> Map.of("t5", "w");
            default -> Map.of();
        };
        after.forEach((next, prev) -> {
            if (latest.containsKey(next) && !completed(latest.get(prev))) {
                problems.add(next + " scheduled while " + prev + " is "
                        + (latest.get(prev) == null ? "absent" : latest.get(prev).path("status").asText()));
            }
        });
        if (type.equals("aw_loop")) {
            for (String ref : latest.keySet()) {
                if (ref.startsWith("lt__")) {
                    int k = Integer.parseInt(ref.substring(4));
                    if (k > 1 && !completed(latest.get("lt__" + (k - 1)))) {
                        problems.add(ref + " scheduled before lt__" + (k - 1) + " completed");
                    }
                }
            }
        }
        ObjectNode d = details("workflowId", wf.id, "type", type, "problems", problems);
        switch (variant) {
            case REOPENED -> Assert.always(
                    problems.isEmpty(),
                    "a task is scheduled only after the task before it completes, after a retry or restart",
                    d);
            case TERMINATED -> Assert.always(
                    problems.isEmpty(), "a task is scheduled only after the task before it completes, after a terminate", d);
            default -> Assert.always(
                    problems.isEmpty(), "a task is scheduled only after the task before it completes", d);
        }
    }

    /** A join completes only once every task it joins on has completed. */
    void checkJoin(Wf wf, String type, JsonNode tasks, Map<String, JsonNode> latest, Variant variant) {
        for (JsonNode t : tasks) {
            if (!t.path("taskType").asText().equals("JOIN") || !completed(t)) {
                continue;
            }
            List<String> open = new ArrayList<>();
            boolean timedOutBranch = false;
            for (JsonNode on : t.path("workflowTask").path("joinOn")) {
                JsonNode branch = latest.get(on.asText());
                if (!completed(branch)) {
                    open.add(on.asText() + ":" + (branch == null ? "absent" : branch.path("status").asText()));
                    for (JsonNode a : tasks) {
                        timedOutBranch |= a.path("referenceTaskName").asText().equals(on.asText())
                                && a.path("status").asText().equals("TIMED_OUT");
                    }
                }
            }
            ObjectNode d = details("workflowId", wf.id, "type", type, "open", open);
            if (variant == Variant.REOPENED) {
                Assert.always(open.isEmpty(), "a join completes only after every branch completes, after a retry or restart", d);
            } else if (variant == Variant.TERMINATED) {
                Assert.always(open.isEmpty(), "a join completes only after every branch completes, after a terminate", d);
            } else if (timedOutBranch) {
                // The JOIN saw a completion that a decide's response timeout then overwrote (ISSUES.md).
                Assert.always(
                        open.isEmpty(), "a join completes only after every branch completes, after a response timeout", d);
            } else {
                Assert.always(open.isEmpty(), "a join completes only after every branch completes", d);
            }
        }
    }

    /** A completed workflow's output is what its completed tasks output. */
    void checkOutput(Wf wf, String type, JsonNode w, Map<String, JsonNode> latest, Variant variant) {
        JsonNode out = w.path("output");
        List<String> problems = new ArrayList<>();
        Defs.OUTPUT_FROM_TASK.getOrDefault(type, Map.of()).forEach((field, ref) -> {
            JsonNode t = latest.get(ref);
            if (!completed(t)) {
                problems.add(ref + " is not completed");
            } else if (!Objects.equals(out.get(field), valueOf(t))) {
                problems.add(field + "=" + out.get(field) + " but " + ref + " output " + valueOf(t));
            }
        });
        switch (type) {
            case "aw_linear" -> {
                if (!Objects.equals(out.get("i"), out.get("a"))) {
                    problems.add("i=" + out.get("i") + " but a=" + out.get("a"));
                }
            }
            case "aw_loop" -> {
                int n = w.path("input").path("n").asInt();
                if (out.path("iter").asInt(-1) != n) {
                    problems.add("iter=" + out.get("iter") + " but n=" + n);
                }
                for (int k = 1; k <= n; k++) {
                    if (!completed(latest.get("lt__" + k))) {
                        problems.add("lt__" + k + " is not completed");
                    }
                }
            }
            case "aw_sub" -> {
                JsonNode sub = latest.get("sub");
                if (!completed(sub)) {
                    problems.add("sub is not completed");
                } else if (!Objects.equals(out.get("subA"), sub.path("outputData").get("a"))) {
                    problems.add("subA=" + out.get("subA") + " but sub output a=" + sub.path("outputData").get("a"));
                }
            }
            case "aw_wait" -> {
                if (!completed(latest.get("w"))) {
                    problems.add("w is not completed");
                } else if (!Objects.equals(out.get("w"), valueOf(latest.get("w")))) {
                    problems.add("w=" + out.get("w") + " but wait output " + valueOf(latest.get("w")));
                }
            }
            default -> {}
        }
        ObjectNode d = details("workflowId", wf.id, "type", type, "problems", problems, "output", out);
        switch (variant) {
            case REOPENED -> Assert.always(
                    problems.isEmpty(), "a completed workflow's output matches its completed tasks, after a retry or restart", d);
            case TERMINATED -> Assert.always(
                    problems.isEmpty(), "a completed workflow's output matches its completed tasks, after a terminate", d);
            default -> Assert.always(problems.isEmpty(), "a completed workflow's output matches its completed tasks", d);
        }
    }

    static Duration seconds(long s) {
        return Duration.ofSeconds(s);
    }
}
