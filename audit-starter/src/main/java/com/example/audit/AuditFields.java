package com.example.audit;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Статический накопитель дополнительных полей для ближайшего события аудита.
 *
 * Значение может появиться в любой точке выполнения метода — вызовите
 * {@link #addAdditionalParameter} там, где оно стало известно, и оно попадёт
 * в details опубликованного события (без инжекта бинов, класс статический).
 *
 * Пример:
 * <pre>
 *     &#64;Audited(eventType = "ORDER_CREATED", action = "CREATE")
 *     ResponseEntity&lt;...&gt; create(...) {
 *         String orderId = orderService.create(order);
 *         AuditFields.addAdditionalParameter("orderId", orderId);
 *         return ResponseEntity.accepted().body(...);
 *     }
 * </pre>
 *
 * Правила:
 * - накопленные параметры расходуются один раз: их забирает ближайшая публикация
 *   события в этом потоке, в соседние вызовы ничего не «перетекает»;
 * - явные details приоритетнее: при совпадении ключей побеждает details;
 * - null-значения и пустые ключи молча пропускаются (fail-safe);
 * - хранилище привязано к потоку (ThreadLocal) — работает и для @Audited,
 *   и для recorder.audited(...), и для прямого record(...).
 *
 * Граница гарантии: в HTTP-приложении накопитель живёт в рамках запроса —
 * {@link AuditContextFilter} очищает его в finally независимо от того,
 * было ли опубликовано событие. В не-HTTP потоках без аспекта (например,
 * @Scheduled, слушатели очередей без @Audited) гарантию очистки держит
 * вызывающий код — либо публикуйте событие (drain), либо вызывайте clear()
 * в том же потоке. Виртуальные потоки Boot 3.2+ смягчают вопрос — носители
 * не переиспользуются между запросами, — но правило зафиксировано явно.
 */
public final class AuditFields {

    private static final ThreadLocal<Map<String, String>> FIELDS = ThreadLocal.withInitial(LinkedHashMap::new);

    private AuditFields() {
    }

    /** Добавить поле к ближайшему событию аудита в этом потоке. */
    public static void addAdditionalParameter(String key, String value) {
        if (key == null || key.isBlank() || value == null) {
            return;
        }
        FIELDS.get().put(key, value);
    }

    /** Перегрузка для любых объектов: значение приводится через String.valueOf. */
    public static void addAdditionalParameter(String key, Object value) {
        if (value == null) {
            return;
        }
        addAdditionalParameter(key, String.valueOf(value));
    }

    /** Забрать и очистить накопленные параметры (вызывает AuditRecorder при публикации). */
    static Map<String, String> drain() {
        Map<String, String> drained = FIELDS.get();
        FIELDS.remove();
        return drained;
    }

    /** Сбросить накопленные параметры без публикации (вызывает AuditAspect до/после вызова). */
    static void clear() {
        FIELDS.remove();
    }

    /** Пуст ли накопитель (для тестов и диагностики — не расходует значения). */
    static boolean isEmpty() {
        return FIELDS.get().isEmpty();
    }
}
