package com.example.audit;

/**
 * Метрики аудита. Интерфейс НЕ содержит micrometer-типов — грузится в любом
 * приложении. Реализация с MeterRegistry ({@link MicrometerAuditMetrics})
 * заводится автоконфигурацией только когда micrometer на classpath; иначе —
 * {@link NoopAuditMetrics}. Поведение аудита от наличия метрик не зависит.
 *
 * Имена метрик:
 * - audit.published  {status=SUCCESS|FAILURE} — события, ушедшие в транспорт;
 * - audit.fallback.written {reason=...} — события, сохранённые в fallback-файл;
 * - audit.restored   — события, возвращённые из fallback в Kafka;
 * - audit.lost       {reason=...} — события, потерянные даже для fallback.
 *
 * Тег reason нормализуется в ограниченный набор категорий (categorize):
 * произвольный текст ошибки нельзя отдавать в метрики — взрыв кардинальности тегов
 * кладёт Prometheus.
 */
public interface AuditMetrics {

    void published(String status);

    void fallbackWritten(String reason);

    void restored(int count);

    void lost(String reason);

    /** Нормализация произвольного текста причины в ограниченный набор категорий. */
    static String categorize(String reason) {
        if (reason == null || reason.isBlank()) return "unknown";
        if (reason.contains("buffer-full")) return "buffer-full";
        if (reason.contains("rejected")) return "executor-rejected";
        if (reason.contains("io-error")) return "io-error";
        if (reason.contains("kafka-unavailable")) return "kafka-unavailable";
        if (reason.contains("shutdown")) return "shutdown";
        return "transport-error";
    }
}
