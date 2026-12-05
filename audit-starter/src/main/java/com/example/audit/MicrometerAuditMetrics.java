package com.example.audit;

import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;

/**
 * Micrometer-реализация метрик аудита. Класс держит MeterRegistry в СВОЕЙ
 * сигнатуре, поэтому загружается только в конфигурации с
 * ConditionalOnClass(name = "io.micrometer.core.instrument.MeterRegistry").
 * Registry может быть null — тогда все вызовы no-op (совместимо со старым
 * поведением AuditMetrics(registry = null)).
 */
@Slf4j
public class MicrometerAuditMetrics implements AuditMetrics {

    private final MeterRegistry registry; // nullable

    public MicrometerAuditMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    @Override
    public void published(String status) {
        count("audit.published", "status", status);
    }

    @Override
    public void fallbackWritten(String reason) {
        count("audit.fallback.written", "reason", AuditMetrics.categorize(reason));
    }

    @Override
    public void restored(int count) {
        if (registry == null || count <= 0) return;
        try {
            registry.counter("audit.restored").increment(count);
        } catch (RuntimeException ex) {
            log.debug("Аудит: метрика audit.restored не записана, причина: {}", ex.getMessage());
        }
    }

    @Override
    public void lost(String reason) {
        count("audit.lost", "reason", AuditMetrics.categorize(reason));
    }

    private void count(String name, String tag, String value) {
        if (registry == null) return;
        try {
            registry.counter(name, tag, value).increment();
        } catch (RuntimeException ex) {
            log.debug("Аудит: метрика {} не записана, причина: {}", name, ex.getMessage());
        }
    }
}
