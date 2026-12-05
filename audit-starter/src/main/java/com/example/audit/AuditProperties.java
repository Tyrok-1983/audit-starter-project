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

    private final Restore restore = new Restore();

    @Data
    public static class Kafka {
        /** Топик публикации событий аудита. */
        private String topic = "audit-events";

        /** Ёмкость асинхронного буфера: при переполнении события уходят в fallback, основной поток никогда не блокируется. */
        private int maxQueueSize = 10_000;

        /** Сколько миллисекунд ждать завершения событий в полёте при остановке приложения (graceful shutdown). */
        private long drainTimeoutMs = 5_000;
    }

    @Data
    public static class Fallback {
        /** Каталог локального fallback-хранилища (JSON Lines). */
        private String dir = "./audit-fallback";

        /** Предельный размер активного fallback-файла в байтах: после него — ротация. */
        private long maxFileSizeBytes = 10 * 1024 * 1024;

        /** Сколько ротированных файлов хранить; старейшие удаляются. */
        private int maxRotatedFiles = 5;

        /** Сколько раз повторить неудачную запись в файл (retry-контур). */
        private int writeRetries = 2;
    }

    @Data
    public static class Restore {
        /** Возвращать ли события из fallback-файла в Kafka, когда брокер снова доступен. */
        private boolean enabled = true;

        /** Период попыток восстановления, мс. */
        private long intervalMs = 30_000;

        /** Максимум событий за один цикл восстановления. */
        private int batchLimit = 1_000;
    }
}
