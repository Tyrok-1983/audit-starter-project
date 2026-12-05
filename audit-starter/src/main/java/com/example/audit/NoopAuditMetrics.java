package com.example.audit;

/**
 * No-op реализация метрик: без micrometer на classpath аудит ведёт себя так же,
 * просто ничего не считает. Все вызовы мгновенны и не бросают исключений.
 */
public class NoopAuditMetrics implements AuditMetrics {

    @Override
    public void published(String status) { }

    @Override
    public void fallbackWritten(String reason) { }

    @Override
    public void restored(int count) { }

    @Override
    public void lost(String reason) { }
}
