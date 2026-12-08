package org.conductoross.antithesis;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/** A minimal REST client for Conductor's HTTP API, with short timeouts. */
final class Http {
    static final ObjectMapper JSON = new ObjectMapper();

    /** Most requests: long enough for a healthy server, short enough that a fault costs a moment. */
    static final Duration TIMEOUT = Duration.ofSeconds(3);

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(1))
            .build();

    private Http() {}

    /**
     * A response. {@code status} is -1 when no response arrived (connection error or timeout); the
     * body then holds the error.
     */
    record Resp(int status, String body) {
        boolean ok() {
            return status / 100 == 2;
        }

        /** The request was refused: it had no effect. */
        boolean rejected() {
            return status / 100 == 4;
        }

        /**
         * No response, or a server error: the request may or may not have taken effect, now or
         * later.
         */
        boolean unknown() {
            return status < 0 || status / 100 == 5;
        }

        JsonNode json() {
            try {
                return body == null || body.isBlank() ? null : JSON.readTree(body);
            } catch (Exception e) {
                return null;
            }
        }

        String brief() {
            String b = body == null ? "" : body.replaceAll("\\s+", " ");
            return status + " " + (b.length() > 300 ? b.substring(0, 300) + "..." : b);
        }
    }

    static Resp get(String url) {
        return send("GET", url, null, TIMEOUT);
    }

    static Resp get(String url, Duration timeout) {
        return send("GET", url, null, timeout);
    }

    static Resp post(String url, Object body) {
        return send("POST", url, body, TIMEOUT);
    }

    static Resp put(String url, Object body) {
        return send("PUT", url, body, TIMEOUT);
    }

    static Resp delete(String url) {
        return send("DELETE", url, null, TIMEOUT);
    }

    static Resp send(String method, String url, Object body, Duration timeout) {
        try {
            HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url)).timeout(timeout);
            if (body == null) {
                b.method(method, HttpRequest.BodyPublishers.noBody());
            } else {
                String text = body instanceof String s ? s : JSON.writeValueAsString(body);
                b.header("Content-Type", "application/json")
                        .method(method, HttpRequest.BodyPublishers.ofString(text));
            }
            b.header("Accept", "application/json, text/plain, */*");
            HttpResponse<String> r = CLIENT.send(b.build(), HttpResponse.BodyHandlers.ofString());
            return new Resp(r.statusCode(), r.body());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Resp(-1, "interrupted");
        } catch (Exception e) {
            return new Resp(-1, e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }
}
