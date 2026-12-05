package com.example.audit;

import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Нормализованное событие аудита.
 * Все поля обязательны к заполнению кодом стартера; потребителю гарантируется
 * целостная структура (пустые значения допускаются только там, где контекст не был доступен).
 */
@Value
@Jacksonized
@Builder(toBuilder = true)
public class AuditEvent {

    /** Уникальный идентификатор события. */
    @Builder.Default
    UUID eventId = UUID.randomUUID();

    /** Момент возникновения события в ISO-8601. */
    @Builder.Default
    String occurredAt = Instant.now().toString();

    /** Имя приложения-источника (audit.application-name). */
    String application;

    /** Тип события, например ORDER_CREATED, ACCESS_DENIED. */
    String eventType;

    /** Пользователь из контекста (заголовок X-User или MDC). */
    String user;

    /** Арендатор из контекста (заголовок X-Tenant). */
    String tenant;

    /** Идентификатор трассировки: из MDC, заголовка X-Trace-Id или сгенерированный. */
    String traceId;

    /** Ресурс, над которым выполняется действие, например /api/orders/42. */
    String resource;

    /** Действие: CREATE / READ / UPDATE / DELETE / CALL. */
    String action;

    /** Итог: SUCCESS / FAILURE / DENIED. */
    String status;

    /** Произвольные детали события. */
    Map<String, String> details;
}
