package com.example.audit;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Декларативный аудит: повесьте аннотацию на метод — и он аудируется.
 *
 * При успехе метода публикуется событие SUCCESS (если recordSuccess = true),
 * при любом исключении — событие FAILURE, в details которого попадают:
 * - method — имя упавшего метода;
 * - error  — класс и текст ошибки (например, "IllegalStateException: order not found: missing").
 * Исключение после записи пробрасывается вызывающему коду НЕИЗМЕННЫМ.
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface Audited {

    /** Тип события, например ORDER_CREATED. */
    String eventType();

    /** Действие: CREATE / READ / UPDATE / DELETE / CALL. */
    String action() default "CALL";

    /** Ресурс; пусто — в ресурс попадает имя метода. */
    String resourceType() default "";

    /** Публиковать ли событие при успешном завершении (неудача публикуется всегда). */
    boolean recordSuccess() default true;
}
