package com.example.audit;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Асинхронная публикация в Kafka.
 *
 * Принцип библиотеки: аудит не ломает основной поток.
 * - публикация уходит в виртуальный поток, вызывающий поток не ждёт брокера;
 * - ограниченный буфер (семафор): при переполнении событие уходит в fallback, а не в OOM;
 * - ключ события = traceId: события одной трассировки попадают в одну партицию
 *   (порядок сохранён), повторы доставки не меняют историю трассировки;
 * - ошибка отправки -> fallback, ни одно событие не теряется молча;
 * - graceful shutdown ({@link #destroy()}): при остановке приложения ждём завершения
 *   отправок в полёте до audit.kafka.drain-timeout-ms — события не гибнут молча;
 * - метрики: audit.published {status} при успехе отправки, fallback-записи
 *   и потери считает {@link AuditMetrics} (registry опционален).
 */
@Slf4j
public class KafkaAuditEventPublisher implements AuditEventPublisher, DisposableBean {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final AuditProperties properties;
    private final FallbackAuditStore fallback;
    private final AuditMetrics metrics;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore buffer;

    public KafkaAuditEventPublisher(KafkaTemplate<?, ?> rawTemplate,
                                    AuditProperties properties,
                                    FallbackAuditStore fallback) {
        this(rawTemplate, properties, fallback, null);
    }

    @SuppressWarnings("unchecked")
    public KafkaAuditEventPublisher(KafkaTemplate<?, ?> rawTemplate,
                                    AuditProperties properties,
                                    FallbackAuditStore fallback,
                                    AuditMetrics metrics) {
        this.kafkaTemplate = (KafkaTemplate<String, Object>) rawTemplate;
        this.properties = properties;
        this.fallback = fallback;
        this.metrics = metrics;
        this.buffer = new Semaphore(properties.getKafka().getMaxQueueSize());
    }

    @Override
    public void publish(AuditEvent event) {
        if (executor.isShutdown()) {
            fallback.store(event, "audit-executor-shutdown");
            return;
        }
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
                buffer.release(); // без шаблона whenComplete не наступит — вернём квот буфера
                return;
            }
            kafkaTemplate.send(properties.getKafka().getTopic(), event.getTraceId(), event)
                    .whenComplete((result, ex) -> {
                        buffer.release();
                        if (ex == null) {
                            if (metrics != null) metrics.published(event.getStatus());
                        } else {
                            log.debug("Аудит: событие {} ушло в fallback, причина: {}", event.getEventId(), ex.getMessage());
                            fallback.store(event, ex.getMessage());
                        }
                    });
        } catch (Exception ex) {
            buffer.release();
            fallback.store(event, ex.getMessage());
        }
    }

    /**
     * Graceful shutdown: дождаться отправок в полёте. Если за drain-timeout не успели —
     * прервать; отправленные-but-unacked события упадут в fallback через whenComplete.
     */
    @Override
    public void destroy() throws InterruptedException {
        executor.shutdown();
        long timeout = Math.max(0, properties.getKafka().getDrainTimeoutMs());
        if (!executor.awaitTermination(timeout, TimeUnit.MILLISECONDS)) {
            executor.shutdownNow();
            log.debug("Аудит: не все отправки завершились за {} мс, остаток прерван", timeout);
        }
    }
}
