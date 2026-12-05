package com.example.audit.demo;

import com.example.audit.AuditEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Консьюмер аудита для демо: показывает полный круговорот события
 * (бизнес-код -> стартер -> Kafka -> подписчик). В реальном проекте на этом месте
 * любая инфраструктура аудита: SIEM, лог-платформа, аналитика.
 *
 * Важно: JsonDeserializer получает ObjectMapper от Spring — тот содержит
 * ParameterNamesModule, без которого Jackson не смог бы создать AuditEvent
 * (у класса единственный all-args конструктор, сериализатор по умолчанию
 * создаёт свой ObjectMapper без этого модуля и падал бы с "no Creators").
 */
@Configuration
class KafkaConfig {

    @Bean
    public ConsumerFactory<String, AuditEvent> auditConsumerFactory(KafkaProperties kafkaProperties,
                                                                    ObjectMapper objectMapper) {
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildConsumerProperties(null));
        JsonDeserializer<AuditEvent> valueDeserializer = new JsonDeserializer<>(AuditEvent.class, objectMapper, false);
        valueDeserializer.addTrustedPackages("*");
        return new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), valueDeserializer);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, AuditEvent> auditListenerFactory(
            ConsumerFactory<String, AuditEvent> auditConsumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, AuditEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(auditConsumerFactory);
        return factory;
    }
}
