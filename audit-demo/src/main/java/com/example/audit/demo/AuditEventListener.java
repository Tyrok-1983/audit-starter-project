package com.example.audit.demo;

import com.example.audit.AuditEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Подписчик топика аудита: логирует события. Так демонстрируется,
 * что событие действительно проходит через реального брокера.
 */
@Slf4j
@Component
class AuditEventListener {

    @KafkaListener(
            topics = "${audit.kafka.topic:audit-events}",
            containerFactory = "auditListenerFactory",
            groupId = "audit-demo-logger")
    void onAuditEvent(AuditEvent event) {
        log.info("AUDIT [{}] user={} tenant={} trace={} resource={} action={} status={} details={}",
                event.getEventType(), event.getUser(), event.getTenant(), event.getTraceId(),
                event.getResource(), event.getAction(), event.getStatus(), event.getDetails());
    }
}
