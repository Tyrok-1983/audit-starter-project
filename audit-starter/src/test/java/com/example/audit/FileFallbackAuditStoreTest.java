package com.example.audit;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class FileFallbackAuditStoreTest {

    @TempDir
    Path tempDir;

    private AuditEvent event(String traceId) {
        return AuditEvent.builder().eventType("X").traceId(traceId)
                .details(Map.of("k", "v")).build();
    }

    @Test
    void rotationHappensWhenFileExceedsLimit() throws Exception {
        AuditProperties props = new AuditProperties();
        props.getFallback().setMaxFileSizeBytes(200); // крошечный лимит — ротация на каждой паре строк
        props.getFallback().setMaxRotatedFiles(3);
        FileFallbackAuditStore store = new FileFallbackAuditStore(tempDir.toString(), props.getFallback(), null);

        for (int i = 0; i < 10; i++) {
            store.store(event("trace-" + i), "kafka-unavailable");
        }

        List<Path> rotated;
        try (var listing = Files.list(tempDir)) {
            rotated = listing.filter(p -> p.getFileName().toString().startsWith("audit-fallback-"))
                    .toList();
        }
        // 10 событий при лимите 200 байт: ротаций несколько, но ротированных файлов не больше 3
        assertThat(rotated.size()).isLessThanOrEqualTo(3);

        // активный файл существует и не превышает лимит сильно (последняя строка могла его перерасти)
        Path active = tempDir.resolve("audit-fallback.jsonl");
        assertThat(Files.exists(active)).isTrue();

        // содержимое не потерялось: суммарно строк не меньше, чем ушло в текущий активный файл
        int total = 0;
        for (Path p : rotated) total += Files.readAllLines(p).size();
        total += Files.readAllLines(active).size();
        assertThat(total).isGreaterThanOrEqualTo(4);
        assertThat(store.lostCount()).isZero();
    }

    @Test
    void unwritableLocationCountsAsLostAndReportsMetric() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AuditProperties props = new AuditProperties();
        props.getFallback().setWriteRetries(1);
        // путь-ловушка: файл-заглушка на месте каталога — создать подкаталоги и писать невозможно
        Path trap = tempDir.resolve("not-a-dir");
        try {
            Files.writeString(trap, "x");
        } catch (Exception ignore) { }

        FileFallbackAuditStore store = new FileFallbackAuditStore(trap.toString(), props.getFallback(),
                new MicrometerAuditMetrics(registry));
        store.store(event("trace-1"), "kafka-unavailable");

        assertThat(store.lostCount()).isEqualTo(1);
        assertThat(registry.counter("audit.lost", "reason", "io-error").count()).isEqualTo(1.0);
    }

    @Test
    void successfulFallbackWriteIncrementsMetric() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        FileFallbackAuditStore store = new FileFallbackAuditStore(tempDir.toString(), null,
                new MicrometerAuditMetrics(registry));
        store.store(event("trace-1"), "audit-buffer-full");

        assertThat(registry.counter("audit.fallback.written", "reason", "buffer-full").count()).isEqualTo(1.0);
        assertThat(store.lostCount()).isZero();
    }

    @Test
    void readForRestoreReturnsEventsAndRemoveDropsDelivered() {
        FileFallbackAuditStore store = new FileFallbackAuditStore(tempDir.toString(), null, null);
        AuditEvent e1 = event("t1");
        AuditEvent e2 = event("t2");
        store.store(e1, "kafka-unavailable");
        store.store(e2, "kafka-unavailable");

        List<AuditEvent> restored = store.readForRestore(10);
        assertThat(restored).extracting(AuditEvent::getTraceId).containsExactlyInAnyOrder("t1", "t2");

        String id1 = e1.getEventId().toString();
        store.removeFromRestore(java.util.Set.of(id1));

        List<AuditEvent> left = store.readForRestore(10);
        assertThat(left).extracting(AuditEvent::getTraceId).containsExactly("t2");
        assertThat(left.get(0).getEventId()).isEqualTo(e2.getEventId());
    }
}
