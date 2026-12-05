package com.example.audit;

/**
 * Контекст аудита в рамках текущего потока.
 *
 * Реализация на ThreadLocal: для servlet-запросов и для Spring Boot 3.2+
 * (virtual threads) ThreadLocal корректен, поскольку каждый запрос обрабатывается
 * в одном потоке (носитель виртуального потока не переиспользуется между запросами).
 *
 * Переход на ScopedValue (JEP 464+) — осознанный кандидат для следующего релиза:
 * API ещё не стабилен, поэтому сейчас честнее ThreadLocal + документированное ограничение:
 * контекст не «перепрыгивает» между потоками через @Async/CompletableFuture —
 * для асинхронных участков используйте копирование контекста вручную
 * (см. AuditContext.capture()).
 */
public final class AuditContext {

    private AuditContext() {
    }

    public record Context(String user, String tenant, String traceId) {
        public static Context UNKNOWN = new Context(null, null, null);
    }

    private static final ThreadLocal<Context> HOLDER = new ThreadLocal<>();

    public static void set(Context context) {
        HOLDER.set(context);
    }

    /** Текущий контекст или UNKNOWN, если поток вне HTTP-обработки. */
    public static Context get() {
        Context ctx = HOLDER.get();
        return ctx != null ? ctx : Context.UNKNOWN;
    }

    public static void clear() {
        HOLDER.remove();
    }

    /**
     * Снимок контекста для передачи в другой поток:
     * Runnable r = ... ; Context captured = AuditContext.capture(); executor.submit(() -> { AuditContext.set(captured); ... });
     */
    public static Context capture() {
        return get();
    }
}
