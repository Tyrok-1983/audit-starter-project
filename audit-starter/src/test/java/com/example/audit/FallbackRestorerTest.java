package com.example.audit;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class FallbackRestorerTest {

    @TempDir
    Path tempDir;

    @Test
    void restoredEventsAreRemovedFromFallbackFile() throws Exception {
        FileFallbackAuditStore store = new FileFallbackAuditStore(tempDir.toString(), null, null);
        AuditEvent e1 = AuditEvent.builder().eventType("X").traceId("t1")
                .details(Map.of("k", "v")).build();
        AuditEvent e2 = AuditEvent.builder().eventType("X").traceId("t2").build();
        store.store(e1, "kafka-unavailable");
        store.store(e2, "kafka-unavailable");

        CopyOnWriteArrayList<String> sent = new CopyOnWriteArrayList<>();
        AuditProperties.Restore config = new AuditProperties.Restore();
        config.setIntervalMs(100);
        FallbackRestorer restorer = new FallbackRestorer(store, event -> {
            sent.add(event.getTraceId());
            return true; // брокер «здоров»
        }, config, null);
        restorer.start();

        await().atMost(5, TimeUnit.SECONDS).until(() ->
                sent.containsAll(java.util.List.of("t1", "t2")));
        await().atMost(5, TimeUnit.SECONDS).until(() -> !store.hasRestorable());

        Path active = tempDir.resolve("audit-fallback.jsonl");
        String content = Files.exists(active) ? Files.readString(active) : "";
        assertThat(content).isEmpty();
        restorer.stop();
    }

    @Test
    void failedAttemptKeepsEventForNextCycle() throws Exception {
        FileFallbackAuditStore store = new FileFallbackAuditStore(tempDir.toString(), null, null);
        AuditEvent e1 = AuditEvent.builder().eventType("X").traceId("t1").build();
        store.store(e1, "kafka-unavailable");

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AuditProperties.Restore config = new AuditProperties.Restore();
        config.setIntervalMs(100);
        FallbackRestorer restorer = new FallbackRestorer(store, event -> false, // брокер всё ещё недоступен
                config, new MicrometerAuditMetrics(registry));
        restorer.start();
        Thread.sleep(300);
        restorer.stop();

        // событие не потеряно и не считается восстановленным
        assertThat(store.hasRestorable()).isTrue();
        assertThat(registry.counter("audit.restored").count()).isZero();
    }
}
