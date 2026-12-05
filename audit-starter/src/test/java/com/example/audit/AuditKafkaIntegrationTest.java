package com.example.audit;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Сквозной тест: AuditRecorder -> KafkaAuditEventPublisher -> реальный брокер (Testcontainers).
 *
 * Значение читаем как byte[] и разбираем через ObjectMapper: так тест не зависит от того,
 * как настроен десериализатор в приложении, и проверяет фактическое содержимое события.
 */
// disabledWithoutDocker: без запущенного Docker тест честно пропускается (SKIPPED),
// а не роняет сборку — интеграционные тесты требуют окружения, юнит-тесты всегда зелёные.
@Testcontainers(disabledWithoutDocker = true)
class AuditKafkaIntegrationTest {

    @Container
    static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.7.1"));

    @TempDir
    Path tempDir;

    @Test
    void eventPublishedThroughStarterReachesBroker() throws Exception {
        Map<String, Object> producerProps = new HashMap<>();
        producerProps.put(org.apache.kafka.clients.producer.ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                KAFKA.getBootstrapServers());
        producerProps.put(org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                org.apache.kafka.common.serialization.StringSerializer.class);
        producerProps.put(org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                JsonSerializer.class);
        producerProps.put(org.apache.kafka.clients.producer.ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        KafkaTemplate<String, Object> template =
                new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(producerProps));
        FallbackAuditStore fallback = new FileFallbackAuditStore(tempDir.toString());
        AuditProperties props = new AuditProperties();
        props.getKafka().setTopic("audit-events-test");

        AuditContext.set(new AuditContext.Context("alice", "acme", "trace-it-1"));
        new AuditRecorder(new KafkaAuditEventPublisher(template, props, fallback), props)
                .record("ORDER_CREATED", "/api/orders/O-1", "CREATE", "SUCCESS", Map.of("amount", "100"));

        // читаем событие из брокера как byte[] — надёжно и независимо от конфигурации
        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "it-" + System.nanoTime());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);

        ObjectMapper mapper = new ObjectMapper();
        KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(consumerProps);
        try {
            consumer.subscribe(List.of("audit-events-test"));
            ConsumerRecord<String, byte[]> record = null;
            for (int i = 0; i < 30 && record == null; i++) {
                for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofSeconds(1))) {
                    record = r;
                }
            }

            assertThat(record).as("событие должно дойти до брокера").isNotNull();
            assertThat(record.key()).isEqualTo("trace-it-1"); // ключ партиции = traceId

            JsonNode json = mapper.readTree(record.value());
            assertThat(json.get("eventType").asText()).isEqualTo("ORDER_CREATED");
            assertThat(json.get("user").asText()).isEqualTo("alice");
            assertThat(json.get("tenant").asText()).isEqualTo("acme");
            assertThat(json.get("traceId").asText()).isEqualTo("trace-it-1");
            assertThat(json.get("status").asText()).isEqualTo("SUCCESS");
            assertThat(json.get("details").get("amount").asText()).isEqualTo("100");

            // fallback пуст — транспорт отработал, ни одно событие не ушло в файлы
            try (var files = Files.list(tempDir)) {
                assertThat(files.count()).isZero();
            }
        } finally {
            consumer.close();
            AuditContext.clear();
        }
    }
}
