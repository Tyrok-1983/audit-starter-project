package com.example.audit;

import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * Автоконфигурация стартера: подключается одной зависимостью,
 * всё поведение настраивается через properties (раздел audit.*).
 *
 * Условные классы вынесены в вложенные конфигурации с проверкой по ИМЕНИ класса:
 * если spring-kafka или AspectJ нет в classpath, вложенный класс не загружается вовсе —
 * это корректная схема для optional-зависимостей (прямая @ConditionalOnClass(Тип.class)
 * в теле конфигурации с ссылками на тип привела бы к NoClassDefFoundError).
 */
@AutoConfiguration
@EnableConfigurationProperties(AuditProperties.class)
@ConditionalOnProperty(prefix = "audit", name = "enabled", havingValue = "true", matchIfMissing = true)
public class AuditAutoConfiguration {

    /**
     * Метрики аудита: условные классы (MicrometerAuditMetrics держит MeterRegistry в
     * сигнатуре) вынесены в вложенные конфигурации с проверкой по ИМЕНИ класса —
     * та же схема, что для spring-kafka и AspectJ. Прямая ссылка на
     * io.micrometer.core.instrument.MeterRegistry в сигнатуре бин-метода внешней
     * конфигурации падала бы ClassNotFoundException в приложениях без micrometer:
     * Spring резолвит типы параметров рефлексией ДО вычисления условий.
     * Взаимно исключающие условия снимают зависимость от порядка вычислений.
     */
    @Configuration(proxyBeanMethods = false)
    @org.springframework.boot.autoconfigure.condition.ConditionalOnClass(
            name = "io.micrometer.core.instrument.MeterRegistry")
    static class MeterRegistryConfiguration {

        @Bean
        @ConditionalOnMissingBean(AuditMetrics.class)
        public AuditMetrics auditMetrics(
                org.springframework.beans.factory.ObjectProvider<io.micrometer.core.instrument.MeterRegistry> registry) {
            return new MicrometerAuditMetrics(registry.getIfAvailable());
        }
    }

    @Configuration(proxyBeanMethods = false)
    @org.springframework.boot.autoconfigure.condition.ConditionalOnMissingClass(
            "io.micrometer.core.instrument.MeterRegistry")
    static class NoMeterRegistryConfiguration {

        @Bean
        @ConditionalOnMissingBean(AuditMetrics.class)
        public AuditMetrics noopAuditMetrics() {
            return new NoopAuditMetrics();
        }
    }

    @Bean
    @ConditionalOnMissingBean(FallbackAuditStore.class)
    public FallbackAuditStore fallbackAuditStore(AuditProperties properties, AuditMetrics metrics) {
        return new FileFallbackAuditStore(properties.getFallback().getDir(), properties.getFallback(), metrics);
    }

    /** Публикация в Kafka, если spring-kafka в classpath; при недоступности брокера — fallback внутри реализации. */
    @Configuration(proxyBeanMethods = false)
    @org.springframework.boot.autoconfigure.condition.ConditionalOnClass(
            name = "org.springframework.kafka.core.KafkaTemplate")
    static class KafkaTransportConfiguration {

        @Bean
        @ConditionalOnMissingBean(AuditEventPublisher.class)
        public AuditEventPublisher kafkaAuditEventPublisher(
                ObjectProvider<KafkaTemplate<?, ?>> kafkaTemplate,
                AuditProperties properties,
                FallbackAuditStore fallback,
                AuditMetrics metrics) {
            return new KafkaAuditEventPublisher(kafkaTemplate.getIfAvailable(), properties, fallback, metrics);
        }

        /**
         * Retry-контур возврата fallback-событий в Kafka. Заводится только при живом
         * KafkaTemplate и включённом audit.restore.enabled.
         */
        @Bean
        @ConditionalOnMissingBean(FallbackRestorer.class)
        @ConditionalOnProperty(prefix = "audit.restore", name = "enabled", havingValue = "true", matchIfMissing = true)
        public DisposableBean fallbackRestorer(ObjectProvider<KafkaTemplate<?, ?>> kafkaTemplate,
                                               FallbackAuditStore fallback,
                                               AuditProperties properties,
                                               AuditMetrics metrics) {
            KafkaTemplate<?, ?> template = kafkaTemplate.getIfAvailable();
            if (template == null || !(fallback instanceof FileFallbackAuditStore fileStore)) {
                return () -> { }; // восстанавливать нечем — no-op
            }
            // send требует конкретных K/V; ObjectProvider<KafkaTemplate<?, ?>> отдаёт capture-дженерик —
            // тот же приём, что в KafkaAuditEventPublisher (событие снабжено traceId-ключом и сериализуемо)
            @SuppressWarnings("unchecked")
            KafkaTemplate<String, Object> typed = (KafkaTemplate<String, Object>) template;
            FallbackRestorer restorer = new FallbackRestorer(fileStore,
                    event -> {
                        try {
                            typed.send(properties.getKafka().getTopic(),
                                    event.getTraceId(), event).get();
                            return true;  // .get() вернул SendResult — доставлено, интерфейс Transport ждёт boolean
                        } catch (Exception ex) {
                            return false; // брокер недоступен — событие остаётся в fallback до следующего цикла
                        }
                    },
                    properties.getRestore(), metrics);
            restorer.start();
            return () -> restorer.stop();
        }
    }

    /** Если транспорта нет вовсе — события аккуратно уходят в fallback, а не в исключение. */
    @Bean
    @ConditionalOnMissingBean(AuditEventPublisher.class)
    public AuditEventPublisher noTransportAuditEventPublisher(FallbackAuditStore fallback) {
        return event -> fallback.store(event, "no-audit-transport");
    }

    @Bean
    @ConditionalOnMissingBean
    public AuditRecorder auditRecorder(AuditEventPublisher publisher, AuditProperties properties) {
        return new AuditRecorder(publisher, properties);
    }

    /** Аспект декларативного аудита (@Audited) — только если AspectJ в classpath. */
    @Configuration(proxyBeanMethods = false)
    @org.springframework.boot.autoconfigure.condition.ConditionalOnClass(
            name = "org.aspectj.lang.ProceedingJoinPoint")
    static class AuditAspectConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public AuditAspect auditAspect(AuditRecorder recorder) {
            return new AuditAspect(recorder);
        }
    }

    @Bean
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    @ConditionalOnMissingBean(AuditContextFilter.class)
    public AuditContextFilter auditContextFilter() {
        return new AuditContextFilter();
    }
}
