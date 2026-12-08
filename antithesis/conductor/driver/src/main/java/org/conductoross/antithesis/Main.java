package org.conductoross.antithesis;

import static org.conductoross.antithesis.Workload.details;
import static org.conductoross.antithesis.Workload.log;

import com.antithesis.sdk.Assert;
import com.antithesis.sdk.Lifecycle;
import com.fasterxml.jackson.databind.JsonNode;
import dev.hegel.Database;
import dev.hegel.Hegel;
import dev.hegel.Phase;
import dev.hegel.Settings;
import dev.hegel.Stateful;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * The driver's entry point: waits for the servers, registers the definitions, reports setup
 * complete, waits for {@code /workload-active}, then runs the state machine forever.
 *
 * <p>Environment:
 *
 * <ul>
 *   <li>{@code CONDUCTOR_URLS}: comma-separated server base URLs.
 *   <li>{@code EVENTUALLY_DISABLED}: set to turn the eventually rule off (local runs).
 *   <li>{@code EVENTUALLY_AFTER_SECONDS}: run the eventually after this many seconds of workload,
 *       whatever the rule draws (local runs).
 *   <li>{@code EVENTUALLY_PROBABILITY}: the eventually rule's draw, default 0.003.
 *   <li>{@code MAX_CONCURRENCY}: the state machine's most workers, default 4.
 * </ul>
 */
public final class Main {
    private Main() {}

    public static void main(String[] args) {
        // A restarted container can come back with a new address: don't cache DNS answers.
        java.security.Security.setProperty("networkaddress.cache.ttl", "1");
        java.security.Security.setProperty("networkaddress.cache.negative.ttl", "0");
        List<String> servers = Arrays.stream(
                        env("CONDUCTOR_URLS", "http://conductor1:8080,http://conductor2:8080").split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
        boolean eventuallyDisabled = !env("EVENTUALLY_DISABLED", "").isBlank();
        double p = Double.parseDouble(env("EVENTUALLY_PROBABILITY", "0.003"));
        int maxConcurrency = Integer.parseInt(env("MAX_CONCURRENCY", "4"));

        waitForServers(servers);
        retry("register task definitions", () -> {
            Http.Resp r = Http.post(servers.get(0) + "/api/metadata/taskdefs", Defs.TASK_DEFS);
            return r.ok() ? null : r.brief();
        });
        retry("register workflow definitions", () -> {
            Http.Resp r = Http.put(servers.get(0) + "/api/metadata/workflow", Defs.WORKFLOW_DEFS);
            if (!r.ok()) {
                return r.brief();
            }
            JsonNode errors = r.json() == null ? null : r.json().path("bulkErrorResults");
            return errors == null || errors.isEmpty() ? null : r.brief();
        });
        for (String s : servers) {
            retry("definitions visible on " + s, () -> {
                List<String> missing = new ArrayList<>();
                for (String t : Defs.TASK_TYPES) {
                    Http.Resp r = Http.get(s + "/api/metadata/taskdefs/" + t);
                    if (!r.ok()) {
                        missing.add(t + "=" + r.status());
                    }
                }
                for (String wf : Defs.WORKFLOW_TYPES) {
                    Http.Resp r = Http.get(s + "/api/metadata/workflow/" + wf + "?version=1");
                    if (!r.ok()) {
                        missing.add(wf + "=" + r.status());
                    }
                }
                return missing.isEmpty() ? null : String.join(" ", missing);
            });
        }

        Lifecycle.setupComplete(details("servers", servers));
        log("setup complete; waiting for /workload-active");
        while (!Files.exists(Path.of("/workload-active"))) {
            Eventually.sleep(100);
        }
        Assert.reachable("the workload starts", null);
        log("the workload starts");

        Workload workload = new Workload(servers, p, eventuallyDisabled);
        String after = env("EVENTUALLY_AFTER_SECONDS", "");
        if (!after.isBlank()) {
            long seconds = Long.parseLong(after);
            Thread t = new Thread(() -> {
                Eventually.sleep(seconds * 1000);
                new Eventually(workload).run();
            });
            t.setDaemon(true);
            t.start();
        }

        Hegel.main(
                args,
                tc -> Stateful.run(
                        workload,
                        tc,
                        Stateful.options()
                                .stepCount(Integer.MAX_VALUE)
                                .minConcurrency(1)
                                .maxConcurrency(maxConcurrency)),
                new Settings().phases(Phase.GENERATE).database(Database.disabled()));
    }

    static String env(String name, String dflt) {
        String v = System.getenv(name);
        return v == null ? dflt : v;
    }

    /** Waits until every server answers its health check. */
    static void waitForServers(List<String> servers) {
        for (String s : servers) {
            retry("health of " + s, () -> {
                Http.Resp r = Http.get(s + "/health");
                return r.ok() ? null : r.brief();
            });
        }
    }

    interface Attempt {
        /** Returns null on success, or why it failed. */
        String run();
    }

    /** Retries until the attempt succeeds, printing why it fails whenever that changes. */
    static void retry(String what, Attempt attempt) {
        String last = null;
        while (true) {
            String why;
            try {
                why = attempt.run();
            } catch (RuntimeException e) {
                why = e.toString();
            }
            if (why == null) {
                log(what + ": done");
                return;
            }
            if (!why.equals(last)) {
                log(what + ": waiting (" + why + ")");
                last = why;
            }
            Eventually.sleep(500);
        }
    }
}
