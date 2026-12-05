package com.example.audit;

/**
 * Транспорт публикации событий аудита. Реализация не должна блокировать вызывающий
 * поток и не должна бросать исключений наружу: аудит не имеет права ломать основной поток.
 */
public interface AuditEventPublisher {
    void publish(AuditEvent event);
}
