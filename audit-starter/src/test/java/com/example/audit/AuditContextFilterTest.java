package com.example.audit;

import jakarta.servlet.ServletException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Тест фильтра контекста. MockFilterChain не используется намеренно:
 * его конструктор в разных версиях spring-test принимает разные типы,
 * а обычная лямбда FilterChain компилируется на любой версии.
 */
class AuditContextFilterTest {

    @AfterEach
    void cleanup() {
        AuditContext.clear();
        AuditFields.clear();
    }

    @Test
    void contextAssembledFromHeadersAndClearedAfterRequest() throws ServletException, IOException {
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.addHeader(AuditContextFilter.USER_HEADER, "alice");
        request.addHeader(AuditContextFilter.TENANT_HEADER, "acme");
        request.addHeader(AuditContextFilter.TRACE_HEADER, "trace-42");
        MockHttpServletResponse response = new MockHttpServletResponse();

        AtomicReference<AuditContext.Context> inside = new AtomicReference<>();
        new AuditContextFilter().doFilter(request, response,
                (req, res) -> inside.set(AuditContext.get()));

        assertThat(inside.get().user()).isEqualTo("alice");
        assertThat(inside.get().tenant()).isEqualTo("acme");
        assertThat(inside.get().traceId()).isEqualTo("trace-42");
        // после обработки контекст очищен — нет утечки между запросами
        assertThat(AuditContext.get()).isEqualTo(AuditContext.Context.UNKNOWN);
    }

    @Test
    void auditFieldsClearedEvenWithoutEventPublished() throws ServletException, IOException {
        // параметр добавлен в середине запроса, но событие так и не опубликовалось —
        // фильтр обязан унести накопитель за собой, иначе он «зависнет» в потоке пула
        MockHttpServletRequest request = new MockHttpServletRequest();
        MockHttpServletResponse response = new MockHttpServletResponse();

        new AuditContextFilter().doFilter(request, response,
                (req, res) -> AuditFields.addAdditionalParameter("orderId", "O-777"));

        assertThat(AuditFields.isEmpty()).isTrue();
    }

    @Test
    void staleAuditFieldsDoNotReachNextDirectRecordOnSameThread()
            throws ServletException, IOException {
        // сценарий-ловушка: запрос добавил параметр без публикации, затем на том же
        // потоке пула другой код пишет событие прямым record(...) — чужих ключей там быть не должно
        MockHttpServletRequest request = new MockHttpServletRequest();
        MockHttpServletResponse response = new MockHttpServletResponse();

        new AuditContextFilter().doFilter(request, response,
                (req, res) -> AuditFields.addAdditionalParameter("staleKey", "stale-value"));

        AuditEventPublisher publisher = org.mockito.Mockito.mock(AuditEventPublisher.class);
        AuditRecorder recorder = new AuditRecorder(publisher, new AuditProperties());

        recorder.record("EV", "res", "CALL", "SUCCESS", java.util.Map.of("realKey", "real-value"));

        org.mockito.ArgumentCaptor<AuditEvent> captor =
                org.mockito.ArgumentCaptor.forClass(AuditEvent.class);
        org.mockito.Mockito.verify(publisher).publish(captor.capture());
        assertThat(captor.getValue().getDetails())
                .containsEntry("realKey", "real-value")
                .doesNotContainKey("staleKey");
    }

    @Test
    void traceIdGeneratedWhenAbsentAndContextCleared() throws ServletException, IOException {
        MockHttpServletRequest request = new MockHttpServletRequest();
        MockHttpServletResponse response = new MockHttpServletResponse();

        AtomicReference<String> generated = new AtomicReference<>();
        new AuditContextFilter().doFilter(request, response,
                (req, res) -> generated.set(AuditContext.get().traceId()));

        // сгенерированный traceId — валидный UUID
        assertThat(UUID.fromString(generated.get()).toString()).isEqualTo(generated.get());
        // контекст очищен после обработки
        assertThat(AuditContext.get()).isEqualTo(AuditContext.Context.UNKNOWN);
    }
}
