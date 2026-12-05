package com.example.audit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.aop.aspectj.annotation.AspectJProxyFactory;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * Тесты аспекта на реальном AOP-прокси (AspectJProxyFactory), не на моках аспекта:
 * проверяется сам механизм перехвата аннотации.
 */
class AuditAspectTest {

    /** Целевой сервис: методы с @Audited, один падает. */
    static class Service {
        @Audited(eventType = "OP", action = "CALL")
        String run(String input) {
            AuditFields.addAdditionalParameter("computed", "mid-" + input); // значение возникает в середине метода
            if ("fail".equals(input)) {
                throw new IllegalStateException("order not found: missing");
            }
            return "ok:" + input;
        }

        @Audited(eventType = "QUIET", action = "CALL", recordSuccess = false)
        String quiet(String input) {
            AuditFields.addAdditionalParameter("leak", "must-not-leak");
            return "ok:" + input;
        }
    }

    private AuditEventPublisher publisher;
    private AuditRecorder recorder;
    private Service proxy;

    @BeforeEach
    void setUp() {
        publisher = mock(AuditEventPublisher.class);
        recorder = new AuditRecorder(publisher, new AuditProperties());
        AspectJProxyFactory factory = new AspectJProxyFactory(new Service());
        factory.addAspect(new AuditAspect(recorder));
        proxy = factory.getProxy();
    }

    @AfterEach
    void cleanup() {
        AuditContext.clear();
        AuditFields.clear();
    }

    @Test
    void successPublishesSuccessEvent() {
        String result = proxy.run("x");

        assertThat(result).isEqualTo("ok:x");
        ArgumentCaptor<AuditEvent> captor = ArgumentCaptor.forClass(AuditEvent.class);
        verify(publisher).publish(captor.capture());
        AuditEvent event = captor.getValue();
        assertThat(event.getEventType()).isEqualTo("OP");
        assertThat(event.getStatus()).isEqualTo("SUCCESS");
        assertThat(event.getDetails()).containsEntry("method", "Service.run(..)");
    }

    @Test
    void failurePublishesFailureEventWithMethodAndErrorThenRethrows() {
        assertThatThrownBy(() -> proxy.run("fail"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("order not found: missing");

        ArgumentCaptor<AuditEvent> captor = ArgumentCaptor.forClass(AuditEvent.class);
        verify(publisher).publish(captor.capture());
        AuditEvent event = captor.getValue();
        assertThat(event.getStatus()).isEqualTo("FAILURE");
        assertThat(event.getDetails()).containsEntry("method", "Service.run(..)");
        assertThat(event.getDetails()).containsEntry("error", "IllegalStateException: order not found: missing");
    }

    @Test
    void transportFailureDoesNotMaskBusinessException() {
        doThrow(new RuntimeException("kafka down")).when(publisher).publish(any());

        assertThatThrownBy(() -> proxy.run("fail"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("order not found: missing");
    }

    @Test
    void recordSuccessFalseSkipsSuccessEvent() {
        String result = proxy.quiet("x");

        assertThat(result).isEqualTo("ok:x");
        verify(publisher, never()).publish(any());
    }

    @Test
    void successEventCarriesFieldsStagedMidMethod() {
        proxy.run("x");

        ArgumentCaptor<AuditEvent> captor = ArgumentCaptor.forClass(AuditEvent.class);
        verify(publisher).publish(captor.capture());
        assertThat(captor.getValue().getDetails()).containsEntry("computed", "mid-x");
    }

    @Test
    void failureEventCarriesFieldsStagedBeforeException() {
        assertThatThrownBy(() -> proxy.run("fail"))
                .isInstanceOf(IllegalStateException.class);

        ArgumentCaptor<AuditEvent> captor = ArgumentCaptor.forClass(AuditEvent.class);
        verify(publisher).publish(captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo("FAILURE");
        assertThat(captor.getValue().getDetails()).containsEntry("computed", "mid-fail");
    }

    @Test
    void fieldsStagedInRecordSuccessFalseCallDoNotLeakToNext() {
        proxy.quiet("x");      // SUCCESS-событие не пишется, поля не должны дожить
        proxy.run("next");     // следующее событие должно быть чистым

        ArgumentCaptor<AuditEvent> captor = ArgumentCaptor.forClass(AuditEvent.class);
        verify(publisher).publish(captor.capture());
        assertThat(captor.getValue().getDetails()).doesNotContainKey("leak");
    }

    @Test
    void fieldsStagedBeforeProxiedCallAreClearedByAspect() {
        AuditFields.addAdditionalParameter("stale", "from-previous-request");
        proxy.run("x");

        ArgumentCaptor<AuditEvent> captor = ArgumentCaptor.forClass(AuditEvent.class);
        verify(publisher).publish(captor.capture());
        assertThat(captor.getValue().getDetails()).doesNotContainKey("stale");
    }
}
