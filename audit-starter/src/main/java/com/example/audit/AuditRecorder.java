package com.example.audit;

import lombok.extern.slf4j.Slf4j;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Основной API библиотеки: точка записи аудита из бизнес-кода.
 * Контекст (user/tenant/traceId) берётся автоматически из {@link AuditContext} —
 * вызывающий код не должен передавать их руками.
 *
 * Fail-safe API:
 * - {@link #recordQuietly} — запись, которая не бросает исключений наружу
 *   (сбой транспорта аудита не должен ломать бизнес-поток);
 * - {@link #audited} / {@link #auditedAction} — обёртка операции: SUCCESS при успехе,
 *   FAILURE (с классом и текстом ошибки) при исключении; исключение пробрасывается неизменным.
 * Для декларативного варианта используйте аннотацию {@link Audited} — её обслуживает {@link AuditAspect}.
 */
@Slf4j
public class AuditRecorder {

    private final AuditEventPublisher publisher;
    private final AuditProperties properties;

    public AuditRecorder(AuditEventPublisher publisher, AuditProperties properties) {
        this.publisher = publisher;
        this.properties = properties;
    }

    public void record(String eventType, String resource, String action, String status,
                       Map<String, String> details) {
        AuditContext.Context ctx = AuditContext.get();
        AuditEvent event = AuditEvent.builder()
                .application(properties.getApplicationName())
                .eventType(eventType)
                .user(ctx.user())
                .tenant(ctx.tenant())
                .traceId(ctx.traceId())
                .resource(resource)
                .action(action)
                .status(status)
                .details(mergeWithAuditFields(details))
                .build();
        publisher.publish(event);
    }

    public void record(String eventType, String resource, String action, String status) {
        record(eventType, resource, action, status, Map.of());
    }

    /**
     * Сливает дополнительные поля из {@link AuditFields} в details события.
     * Явные details приоритетнее: при совпадении ключей побеждает details.
     * Накопитель после слива очищается — поля расходуются один раз.
     */
    private static Map<String, String> mergeWithAuditFields(Map<String, String> details) {
        Map<String, String> staged = AuditFields.drain();
        if (staged.isEmpty()) {
            return details == null ? Map.of() : Map.copyOf(details);
        }
        Map<String, String> merged = new LinkedHashMap<>(staged);
        if (details != null) {
            merged.putAll(details);
        }
        return Map.copyOf(merged);
    }

    /** Запись без исключений наружу: ошибка транспорта логируется и не влияет на бизнес-поток. */
    public void recordQuietly(String eventType, String resource, String action, String status,
                              Map<String, String> details) {
        try {
            record(eventType, resource, action, status, details);
        } catch (RuntimeException ex) {
            log.warn("Аудит: событие {} не опубликовано, причина: {}", eventType, ex.getMessage());
        }
    }

    public void recordQuietly(String eventType, String resource, String action, String status) {
        recordQuietly(eventType, resource, action, status, Map.of());
    }

    /** Fail-safe обёртка операции с результатом: SUCCESS при успехе, FAILURE при исключении. */
    public <T> T audited(String eventType, String resource, String action, Supplier<T> operation) {
        return audited(eventType, resource, action, Map.of(), operation);
    }

    public <T> T audited(String eventType, String resource, String action,
                         Map<String, String> baseDetails, Supplier<T> operation) {
        try {
            T result = operation.get();
            recordQuietly(eventType, resource, action, "SUCCESS", baseDetails);
            return result;
        } catch (RuntimeException ex) {
            recordQuietly(eventType, resource, action, "FAILURE", withError(baseDetails, ex));
            throw ex;
        }
    }

    /** Fail-safe обёртка операции без результата. */
    public void auditedAction(String eventType, String resource, String action, Runnable operation) {
        audited(eventType, resource, action, () -> {
            operation.run();
            return null;
        });
    }

    private static Map<String, String> withError(Map<String, String> base, Throwable ex) {
        String error = ex.getClass().getSimpleName()
                + (ex.getMessage() == null || ex.getMessage().isBlank() ? "" : ": " + ex.getMessage());
        Map<String, String> merged = new LinkedHashMap<>(base == null ? Map.of() : base);
        merged.put("error", error);
        return merged;
    }
}
