package com.example.audit.demo;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Сценарий graceful degradation: Kafka недоступна (порт 19092 никто не слушает),
 * но запрос всё равно проходит, а событие попадает в fallback-файл.
 *
 * Тестовые проперти критичны:
 *  - bootstrap-servers localhost:19092 — резолвимый адрес вместо docker-compose-имени kafka:9092
 *    (без этого консьюмер падает на конструировании: No resolvable bootstrap urls);
 *  - авто-старт листенера выключен — @KafkaListener не поднимается в тесте;
 *  - audit.fallback.dir=target/audit-fallback — путь, доступный на любой ОС, включая Windows;
 *  - продюсер fast-fail: delivery.timeout.ms по умолчанию — 120 секунд ретраев,
 *    тест заканчивался бы раньше, чем сработал callback о неудаче. С короткими
 *    таймаутами ошибка доставки приходит за секунды — и событие уходит в fallback.
 *    Вложенная карта spring.kafka.producer.properties.* передаётся напрямую в Kafka-клиент:
 *    отдельного свойства spring.kafka.producer.max-block-ms в Boot нет (было бы проигнорировано).
 */
@SpringBootTest(properties = {
        "spring.kafka.producer.bootstrap-servers=localhost:19092",
        "spring.kafka.consumer.bootstrap-servers=localhost:19092",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.producer.properties.max.block.ms=2000",
        "spring.kafka.producer.properties.delivery.timeout.ms=3000",
        "spring.kafka.producer.properties.request.timeout.ms=1000",
        "spring.kafka.producer.properties.retry.backoff.ms=100",
        "spring.kafka.producer.retries=0",
        "audit.fallback.dir=target/audit-fallback"
})
@AutoConfigureMockMvc
class AuditDemoApplicationTests {

    private static final Path FALLBACK_DIR = Path.of("target", "audit-fallback");
    private static final Path FALLBACK_FILE = FALLBACK_DIR.resolve("audit-fallback.jsonl");

    @Autowired
    private MockMvc mockMvc;

    private final ObjectMapper mapper = new ObjectMapper();

    @BeforeAll
    static void cleanFallbackDir() throws IOException {
        // Чистый прогон: без этого события от прошлых запусков дали бы ложный "зелёный" тест.
        if (Files.exists(FALLBACK_DIR)) {
            try (var walk = Files.walk(FALLBACK_DIR)) {
                walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                    try {
                        Files.delete(p);
                    } catch (IOException ignored) {
                    }
                });
            }
        }
    }

    @Test
    void createOrderReturnsIdAndDoesNotFailOnKafkaAbsence() throws Exception {
        String response = mockMvc.perform(post("/api/orders")
                        .header("X-User", "alice")
                        .header("X-Tenant", "acme")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"amount\": 100}"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.orderId").exists())
                .andReturn().getResponse().getContentAsString();

        String orderId = mapper.readTree(response).get("orderId").asText();

        // Асинхронная публикация не удалась -> событие обязано оказаться в fallback.
        // Ждём, а не спим: деградация подтверждается фактом, а не отсутствием исключения.
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(FALLBACK_FILE).exists();
            List<String> lines = Files.readAllLines(FALLBACK_FILE, StandardCharsets.UTF_8);
            assertThat(lines).isNotEmpty();
            JsonNode last = mapper.readTree(lines.get(lines.size() - 1));
            assertThat(last.get("eventType").asText()).isEqualTo("ORDER_CREATED");
            assertThat(last.get("status").asText()).isEqualTo("SUCCESS");
            assertThat(last.get("user").asText()).isEqualTo("alice");
            assertThat(last.get("tenant").asText()).isEqualTo("acme");
            assertThat(last.get("traceId").asText()).isNotBlank();
            assertThat(last.get("details").get("method").asText()).contains("create");
            assertThat(last.has("reason")).isTrue();
            // Сквозной путь AuditFields: orderId стейджится в середине метода контроллера
            // и обязан догнать событие в details — значение совпадает с orderId из ответа.
            assertThat(last.get("details").get("orderId").asText()).isEqualTo(orderId);
        });
    }
}
