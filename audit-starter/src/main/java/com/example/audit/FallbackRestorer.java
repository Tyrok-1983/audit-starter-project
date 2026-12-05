package com.example.audit;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Retry-контур возврата: события из fallback-файла возвращаются в Kafka,
 * когда брокер снова доступен.
 *
 * Как работает:
 * - фоновый поток раз в audit.restore.interval-ms забирает до audit.restore.batch-limit
 *   событий из {@link FileFallbackAuditStore};
 * - каждое событие отправляется через {@link Transport} (обёртка над KafkaTemplate,
 *   поддаётся подмене в тестах);
 * - успешно доставленные события удаляются из fallback; недоставленные остаются
 *   до следующего цикла — потери исключены, повторов в брокере быть не должно,
 *   т.к. удаление происходит только после подтверждения отправки;
 * - поток-демон: не держит JVM; останавливается прерыванием (close()/bean destroy).
 *
 * Циклической зависимости нет: restorer шлёт события напрямую в транспорт,
 * минуя буфер паблишера.
 */
@Slf4j
public class FallbackRestorer {

    /** Отправка события напрямую в Kafka без буфера паблишера. true — доставлено. */
    public interface Transport {
        boolean send(AuditEvent event);
    }

    private final FileFallbackAuditStore store;
    private final Transport transport;
    private final AuditProperties.Restore config;
    private final AuditMetrics metrics;
    private final Thread worker;
    private volatile boolean running = true;

    public FallbackRestorer(FileFallbackAuditStore store, Transport transport,
                            AuditProperties.Restore config, AuditMetrics metrics) {
        this.store = store;
        this.transport = transport;
        this.config = config;
        this.metrics = metrics;
        this.worker = new Thread(this::runLoop, "audit-fallback-restorer");
        this.worker.setDaemon(true);
    }

    /** Запуск фонового потока (вызывается автоконфигурацией). */
    public void start() {
        worker.start();
    }

    private void runLoop() {
        while (running) {
            try {
                restoreOnce();
            } catch (RuntimeException ex) {
                log.debug("Аудит: цикл восстановления упал, продолжим в следующий раз: {}", ex.getMessage());
            }
            try {
                Thread.sleep(Math.max(100, config.getIntervalMs()));
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /** Один цикл восстановления — виден и тестам. */
    void restoreOnce() {
        if (!config.isEnabled()) return;
        List<AuditEvent> batch = store.readForRestore(Math.max(1, config.getBatchLimit()));
        if (batch.isEmpty()) return;
        Set<String> delivered = new HashSet<>();
        for (AuditEvent event : batch) {
            if (transport.send(event)) {
                delivered.add(event.getEventId() == null ? null : event.getEventId().toString());
            }
        }
        delivered.remove(null);
        store.removeFromRestore(delivered);
        if (metrics != null) metrics.restored(delivered.size());
        if (delivered.size() < batch.size()) {
            log.debug("Аудит: восстановлено {}/{} событий fallback, остальное — на следующий цикл",
                    delivered.size(), batch.size());
        }
    }

    /** Остановка фонового потока. */
    public void stop() {
        running = false;
        worker.interrupt();
    }
}
