package com.example.audit;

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

    @Bean
    @ConditionalOnMissingBean(FallbackAuditStore.class)
    public FallbackAuditStore fallbackAuditStore(AuditProperties properties) {
        return new FileFallbackAuditStore(properties.getFallback().getDir());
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
                FallbackAuditStore fallback) {
            return new KafkaAuditEventPublisher(kafkaTemplate.getIfAvailable(), properties, fallback);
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
