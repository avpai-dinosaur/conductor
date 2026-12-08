package org.conductoross.antithesis;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicLong;

/**
 * What the driver knows about the system: every workflow it started or saw, every task it worked
 * on, and every value it sent. Times are {@link System#nanoTime()}.
 */
final class Model {
    /** Values are unique across the run, so every output can be traced to the update that sent it. */
    final AtomicLong nextValue = new AtomicLong(1);

    final AtomicLong nextCorrelation = new AtomicLong(1);

    /** Workflows by ID: those whose start was acknowledged, and those found through their tasks. */
    final Map<String, Wf> workflows = new ConcurrentHashMap<>();

    /** Starts that got no answer, by correlation ID: each may or may not have created a workflow. */
    final Map<String, String> unknownStarts = new ConcurrentHashMap<>();

    /** Workflows forgotten by pruning: never tracked again, since their values are gone. */
    final Set<String> forgottenIds = ConcurrentHashMap.newKeySet();

    /** Tasks by ID. */
    final Map<String, TaskRec> tasks = new ConcurrentHashMap<>();

    /** Every value sent in an update, and what it was sent for. */
    final Map<Long, ValueRec> values = new ConcurrentHashMap<>();

    /** Tasks polled and not yet updated: what the workers hold. */
    final ConcurrentLinkedDeque<JsonNode> inHand = new ConcurrentLinkedDeque<>();

    /** {@code taskId} is null for values sent by reference name, such as a WAIT task's signal. */
    record ValueRec(String workflowId, String ref, String taskId) {}

    static long now() {
        return System.nanoTime();
    }

    long newValue(String workflowId, String ref, String taskId) {
        long v = nextValue.getAndIncrement();
        values.put(v, new ValueRec(workflowId, ref, taskId));
        Wf wf = workflows.get(workflowId);
        if (wf != null) {
            wf.addValue(v);
        }
        return v;
    }

    /** Tracks a workflow found through a task or a query. Returns null for a forgotten one. */
    Wf discover(String workflowId, String type) {
        if (forgottenIds.contains(workflowId)) {
            return null;
        }
        return workflows.computeIfAbsent(workflowId, id -> new Wf(id, type, null, 0, false, now(), true));
    }

    TaskRec task(String taskId, String workflowId, String ref) {
        TaskRec rec = tasks.computeIfAbsent(taskId, id -> new TaskRec(id, workflowId, ref));
        Wf wf = workflows.get(workflowId);
        if (wf != null) {
            wf.addTask(taskId);
        }
        return rec;
    }

    /** Forgets a workflow, its tasks and its values, to keep memory bounded. */
    void forget(Wf wf) {
        wf.forgotten = true;
        forgottenIds.add(wf.id);
        workflows.remove(wf.id);
        synchronized (wf) {
            wf.taskIds.forEach(tasks::remove);
            wf.values.forEach(values::remove);
        }
    }

    List<Wf> snapshot() {
        return new ArrayList<>(workflows.values());
    }

    /** One workflow, as the driver has seen it. Mutated under its own lock. */
    static final class Wf {
        final String id;
        final String type;
        final String correlationId;
        /** The loop count, for aw_loop. */
        final int n;
        /** Only these workflows get retry and restart, which reopen a finished workflow. */
        final boolean reopenable;

        final long createdAt;
        /** Found through its tasks (a sub-workflow, or a start with an unknown outcome). */
        final boolean discovered;

        final Set<String> taskIds = ConcurrentHashMap.newKeySet();
        /** Set before the workflow's tasks and values are forgotten. */
        volatile boolean forgotten;
        final Set<Long> values = ConcurrentHashMap.newKeySet();

        // The latest observation.
        String lastStatus = "RUNNING";
        long lastReadEnd;
        JsonNode lastRead;

        /** The first terminal status seen, and when the read that saw it ended (0 if none). */
        String terminalStatus;
        long terminalSeenAt;

        /** Any retry or restart sent: the workflow may run again. */
        long reopenSentAt;
        /** A retry or restart is in flight: the driver sends one at a time per workflow. */
        boolean reopening;

        /** When an acknowledged terminate was sent and acknowledged (0 if none). */
        long terminateSentAt;
        long terminateAckAt;

        /** Pauses and resumes: see {@link #pauseHolds}. */
        long pauseSentAt;
        long pauseAckAt;
        long lastResumeEnd;
        int resumesUnresolved;

        Wf(String id, String type, String correlationId, int n, boolean reopenable, long createdAt, boolean discovered) {
            this.id = id;
            this.type = type;
            this.correlationId = correlationId;
            this.n = n;
            this.reopenable = reopenable;
            this.createdAt = createdAt;
            this.discovered = discovered;
        }

        void addTask(String taskId) {
            taskIds.add(taskId);
        }

        void addValue(long v) {
            values.add(v);
        }

        synchronized boolean terminalSeen() {
            return terminalStatus != null;
        }

        /**
         * Whether an acknowledged pause must still hold for a read that starts at {@code readStart}:
         * the pause was acknowledged before the read, and every resume sent for this workflow ended
         * before the pause was sent, so none of them can take effect after it.
         */
        synchronized boolean pauseHolds(long readStart) {
            return pauseAckAt != 0
                    && pauseAckAt < readStart
                    && resumesUnresolved == 0
                    && lastResumeEnd < pauseSentAt
                    && terminateSentAt == 0
                    && reopenSentAt == 0;
        }

        synchronized boolean isLive() {
            return !Workload.isTerminal(lastStatus);
        }
    }

    /** One task, as the driver has seen it. */
    static final class TaskRec {
        final String taskId;
        final String workflowId;
        final String ref;

        /** How many polls handed this task out. */
        int polls;

        /** When the first acknowledgement of a COMPLETED update for this task arrived (0 if none). */
        long completeAckAt;

        /** The COMPLETED status first seen in a read, its value, and when that read ended. */
        long seenCompletedAt;
        JsonNode seenCompletedValue;

        TaskRec(String taskId, String workflowId, String ref) {
            this.taskId = taskId;
            this.workflowId = workflowId;
            this.ref = ref;
        }
    }
}
