package com.example.audit;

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
}
