package org.conductoross.antithesis;

import java.util.List;
import java.util.Map;

/**
 * The task and workflow definitions the driver registers at setup. Every worker task outputs
 * {@code {"v": <unique value>}}, and each workflow's output copies those values, so every output
 * can be traced back to the update that produced it.
 */
final class Defs {
    private Defs() {}

    static final String OWNER = "antithesis@example.com";

    /** The worker (SIMPLE) task types the driver polls. */
    static final List<String> TASK_TYPES = List.of("aw_a", "aw_b");

    /** Workflow types, with the weight the start rule draws them by. */
    static final List<String> WORKFLOW_TYPES = List.of("aw_linear", "aw_fork", "aw_loop", "aw_sub", "aw_wait");

    /** For each workflow type: output field -> reference name of the worker task it copies. */
    static final Map<String, Map<String, String>> OUTPUT_FROM_TASK = Map.of(
            "aw_linear", Map.of("a", "t1", "b", "t2"),
            "aw_fork", Map.of("f1", "f1", "f2", "f2", "f3", "f3", "t3", "t3"),
            "aw_loop", Map.of(),
            "aw_sub", Map.of("t4", "t4"),
            "aw_wait", Map.of("t5", "t5"));

    // Retries and response timeouts are short, so a task a worker abandons is retried within the
    // length of a timeline, and a workflow whose tasks keep failing ends within it.
    static final String TASK_DEFS = """
            [
              {"name": "aw_a", "retryCount": 2, "retryLogic": "FIXED", "retryDelaySeconds": 1,
               "timeoutSeconds": 300, "responseTimeoutSeconds": 10, "timeoutPolicy": "RETRY",
               "ownerEmail": "%1$s"},
              {"name": "aw_b", "retryCount": 2, "retryLogic": "FIXED", "retryDelaySeconds": 1,
               "timeoutSeconds": 300, "responseTimeoutSeconds": 10, "timeoutPolicy": "RETRY",
               "ownerEmail": "%1$s"}
            ]
            """.formatted(OWNER);

    static final String WORKFLOW_DEFS = """
            [
              {"name": "aw_linear", "version": 1, "schemaVersion": 2, "ownerEmail": "%1$s",
               "restartable": true, "timeoutSeconds": 0, "timeoutPolicy": "ALERT_ONLY",
               "tasks": [
                 {"name": "aw_a", "taskReferenceName": "t1", "type": "SIMPLE",
                  "inputParameters": {"wf": "${workflow.workflowId}"}},
                 {"name": "inl", "taskReferenceName": "inl", "type": "INLINE",
                  "inputParameters": {"evaluatorType": "value-param", "expression": "x",
                                      "x": "${t1.output.v}"}},
                 {"name": "aw_b", "taskReferenceName": "t2", "type": "SIMPLE",
                  "inputParameters": {"prev": "${inl.output.result}"}}
               ],
               "outputParameters": {"a": "${t1.output.v}", "i": "${inl.output.result}",
                                    "b": "${t2.output.v}"}},

              {"name": "aw_fork", "version": 1, "schemaVersion": 2, "ownerEmail": "%1$s",
               "restartable": true, "timeoutSeconds": 0, "timeoutPolicy": "ALERT_ONLY",
               "tasks": [
                 {"name": "fork", "taskReferenceName": "fork", "type": "FORK_JOIN",
                  "forkTasks": [
                    [{"name": "aw_a", "taskReferenceName": "f1", "type": "SIMPLE"}],
                    [{"name": "aw_b", "taskReferenceName": "f2", "type": "SIMPLE"}],
                    [{"name": "aw_a", "taskReferenceName": "f3", "type": "SIMPLE"}]
                  ]},
                 {"name": "join", "taskReferenceName": "join", "type": "JOIN",
                  "joinOn": ["f1", "f2", "f3"]},
                 {"name": "aw_b", "taskReferenceName": "t3", "type": "SIMPLE"}
               ],
               "outputParameters": {"f1": "${f1.output.v}", "f2": "${f2.output.v}",
                                    "f3": "${f3.output.v}", "t3": "${t3.output.v}"}},

              {"name": "aw_loop", "version": 1, "schemaVersion": 2, "ownerEmail": "%1$s",
               "restartable": true, "timeoutSeconds": 0, "timeoutPolicy": "ALERT_ONLY",
               "inputParameters": ["n"],
               "tasks": [
                 {"name": "lp", "taskReferenceName": "lp", "type": "DO_WHILE",
                  "inputParameters": {"n": "${workflow.input.n}"},
                  "loopCondition": "if ($.lp['iteration'] < $.n) { true; } else { false; }",
                  "loopOver": [{"name": "aw_a", "taskReferenceName": "lt", "type": "SIMPLE"}]}
               ],
               "outputParameters": {"iter": "${lp.output.iteration}"}},

              {"name": "aw_sub", "version": 1, "schemaVersion": 2, "ownerEmail": "%1$s",
               "restartable": true, "timeoutSeconds": 0, "timeoutPolicy": "ALERT_ONLY",
               "tasks": [
                 {"name": "sub", "taskReferenceName": "sub", "type": "SUB_WORKFLOW",
                  "subWorkflowParam": {"name": "aw_linear", "version": 1}},
                 {"name": "aw_b", "taskReferenceName": "t4", "type": "SIMPLE"}
               ],
               "outputParameters": {"subA": "${sub.output.a}", "subB": "${sub.output.b}",
                                    "t4": "${t4.output.v}"}},

              {"name": "aw_wait", "version": 1, "schemaVersion": 2, "ownerEmail": "%1$s",
               "restartable": true, "timeoutSeconds": 0, "timeoutPolicy": "ALERT_ONLY",
               "tasks": [
                 {"name": "w", "taskReferenceName": "w", "type": "WAIT"},
                 {"name": "aw_a", "taskReferenceName": "t5", "type": "SIMPLE"}
               ],
               "outputParameters": {"w": "${w.output.sig}", "t5": "${t5.output.v}"}}
            ]
            """.formatted(OWNER);
}
