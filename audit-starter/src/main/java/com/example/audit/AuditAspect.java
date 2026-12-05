package com.example.audit;

import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

/**
 * Аспект декларативного аудита: перехватывает методы с {@link Audited}.
 *
 * Гарантии:
 * - исключение метода НЕ глотается: сначала пишется событие FAILURE
 *   (имя метода + текст ошибки), затем исключение пробрасывается неизменным;
 * - запись идёт через {@link AuditRecorder#recordQuietly}: сбой самого транспорта
 *   аудита не замаскирует бизнес-ошибку и не сломает основной поток.
 */
@Aspect
public class AuditAspect {

    private static final Logger log = LoggerFactory.getLogger(AuditAspect.class);

    private final AuditRecorder recorder;

    public AuditAspect(AuditRecorder recorder) {
        this.recorder = recorder;
    }

    @Around("@annotation(audited)")
    public Object auditAround(ProceedingJoinPoint pjp, Audited audited) throws Throwable {
        String method = pjp.getSignature().toShortString();
        String resource = audited.resourceType().isBlank() ? method : audited.resourceType();
        AuditFields.clear(); // параметры не должны перетечь из предыдущего вызова этого же потока
        try {
            Object result = pjp.proceed();
            if (audited.recordSuccess()) {
                recorder.recordQuietly(audited.eventType(), resource, audited.action(), "SUCCESS",
                        Map.of("method", method));
            } else {
                AuditFields.clear(); // SUCCESS-событие не пишется: поля не должны дожить до следующего вызова
            }
            return result;
        } catch (Throwable ex) {
            String error = ex.getClass().getSimpleName()
                    + (ex.getMessage() == null || ex.getMessage().isBlank() ? "" : ": " + ex.getMessage());
            log.debug("Аудит: FAILURE для {}, причина: {}", method, error);
            recorder.recordQuietly(audited.eventType(), resource, audited.action(), "FAILURE",
                    Map.of("method", method, "error", error));
            AuditFields.clear(); // FAILURE-событие уже забрало поля; чистим на случай recordQuietly-сбоя
            throw ex;
        }
    }
}
