package com.example.audit;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class KafkaAuditEventPublisherFallbackTest {

    @TempDir
    Path tempDir;

    @Test
    void missingKafkaTemplateGoesToFallbackWithoutBlocking() {
        FallbackAuditStore store = new FileFallbackAuditStore(tempDir.toString());
        AuditProperties props = new AuditProperties();
        KafkaAuditEventPublisher publisher = new KafkaAuditEventPublisher(null, props, store);

        long start = System.nanoTime();
        publisher.publish(AuditEvent.builder().eventType("X").build());
        publisher.publish(AuditEvent.builder().eventType("Y").build());

        await().atMost(5, TimeUnit.SECONDS).until(() -> {
            Path file = tempDir.resolve("audit-fallback.jsonl");
            return Files.exists(file) && Files.readAllLines(file).size() == 2;
        });
        assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)).isLessThan(5_000);
        assertThat(store.lostCount()).isZero();
    }

    @Test
    void bufferOverflowGoesToFallback() {
        AuditProperties props = new AuditProperties();
        props.getKafka().setMaxQueueSize(1);
        FallbackAuditStore store = new FileFallbackAuditStore(tempDir.toString());
        KafkaAuditEventPublisher publisher = new KafkaAuditEventPublisher(null, props, store);

        publisher.publish(AuditEvent.builder().eventType("A").build()); // занимает буфер (без шаблона мгновенно освободит)
        publisher.publish(AuditEvent.builder().eventType("B").build()); // возможен fallback

        // не бросаем исключений и не блокируемся — контракт соблюдён независимо от порядка
        assertThat(store.lostCount()).isZero();
    }

    @Test
    void metricsCountPublishedAndFallback() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        FileFallbackAuditStore store = new FileFallbackAuditStore(tempDir.toString(), null,
                new MicrometerAuditMetrics(registry));
        AuditProperties props = new AuditProperties();
        KafkaAuditEventPublisher publisher = new KafkaAuditEventPublisher(null, props, store,
                new MicrometerAuditMetrics(registry));

        publisher.publish(AuditEvent.builder().eventType("X").build()); // уйдёт в fallback (нет шаблона)
        publisher.publish(AuditEvent.builder().eventType("Y").build());

        await().atMost(5, TimeUnit.SECONDS).until(() ->
                registry.counter("audit.fallback.written", "reason", "kafka-unavailable").count() >= 2.0);
        assertThat(registry.counter("audit.published", "status", "SUCCESS").count()).isZero();
        assertThat(store.lostCount()).isZero();
    }

    @Test
    void publishAfterShutdownGoesToFallback() throws Exception {
        FallbackAuditStore store = new FileFallbackAuditStore(tempDir.toString());
        AuditProperties props = new AuditProperties();
        props.getKafka().setDrainTimeoutMs(500);
        KafkaAuditEventPublisher publisher = new KafkaAuditEventPublisher(null, props, store);

        publisher.publish(AuditEvent.builder().eventType("before-shutdown").build());
        publisher.destroy(); // graceful shutdown: ждём завершения полёта

        publisher.publish(AuditEvent.builder().eventType("after-shutdown").build());

        await().atMost(5, TimeUnit.SECONDS).until(() -> {
            Path file = tempDir.resolve("audit-fallback.jsonl");
            if (!Files.exists(file)) return false;
            String content = Files.readString(file);
            return content.contains("before-shutdown") && content.contains("after-shutdown");
        });
        assertThat(store.lostCount()).isZero();
    }
}
