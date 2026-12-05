package com.example.audit;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;

/**
 * Асинхронная публикация в Kafka.
 *
 * Принцип библиотеки: аудит не ломает основной поток.
 * - публикация уходит в виртуальный поток, вызывающий поток не ждёт брокера;
 * - ограниченный буфер (семафор): при переполнении событие уходит в fallback, а не в OOM;
 * - ключ события = traceId: события одной трассировки попадают в одну партицию
 *   (порядок сохранён), повторы доставки не меняют историю трассировки;
 * - ошибка отправки -> fallback, ни одно событие не теряется молча.
 */
@Slf4j
public class KafkaAuditEventPublisher implements AuditEventPublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final AuditProperties properties;
    private final FallbackAuditStore fallback;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore buffer;

    @SuppressWarnings("unchecked")
    public KafkaAuditEventPublisher(KafkaTemplate<?, ?> rawTemplate,
                                    AuditProperties properties,
                                    FallbackAuditStore fallback) {
        this.kafkaTemplate = (KafkaTemplate<String, Object>) rawTemplate;
        this.properties = properties;
        this.fallback = fallback;
        this.buffer = new Semaphore(properties.getKafka().getMaxQueueSize());
    }

    @Override
    public void publish(AuditEvent event) {
        if (!buffer.tryAcquire()) {
            fallback.store(event, "audit-buffer-full");
            return;
        }
        try {
            executor.submit(() -> send(event));
        } catch (RejectedExecutionException ex) {
            buffer.release();
            fallback.store(event, "audit-executor-rejected");
        }
    }

    private void send(AuditEvent event) {
        try {
            if (kafkaTemplate == null) {
                fallback.store(event, "kafka-unavailable");
                return;
            }
            kafkaTemplate.send(properties.getKafka().getTopic(), event.getTraceId(), event)
                    .whenComplete((result, ex) -> {
                        buffer.release();
                        if (ex != null) {
                            log.debug("Аудит: событие {} ушло в fallback, причина: {}", event.getEventId(), ex.getMessage());
                            fallback.store(event, ex.getMessage());
                        }
                    });
        } catch (Exception ex) {
            buffer.release();
            fallback.store(event, ex.getMessage());
        }
    }
}
