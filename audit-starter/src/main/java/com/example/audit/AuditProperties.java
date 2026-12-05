package com.example.audit;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Конфигурация аудита. Все значения имеют разумные дефолты — стартер работает
 * сразу после подключения зависимости, без единой строки конфигурации.
 */
@Data
@ConfigurationProperties(prefix = "audit")
public class AuditProperties {

    /** Полный выключатель аудита: false убирает фильтр и публикацию из контекста. */
    private boolean enabled = true;

    /** Имя приложения-источника — попадает в каждое событие. */
    private String applicationName = "app";

    private final Kafka kafka = new Kafka();

    private final Fallback fallback = new Fallback();

    @Data
    public static class Kafka {
        /** Топик публикации событий аудита. */
        private String topic = "audit-events";

        /** Ёмкость асинхронного буфера: при переполнении события уходят в fallback, основной поток никогда не блокируется. */
        private int maxQueueSize = 10_000;
    }

    @Data
    public static class Fallback {
        /** Каталог локального fallback-хранилища (JSON Lines). */
        private String dir = "./audit-fallback";
    }
}
