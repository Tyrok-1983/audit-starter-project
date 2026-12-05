package com.example.audit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

class AuditRecorderTest {

    private AuditEventPublisher publisher;

    @BeforeEach
    void setUp() {
        publisher = mock(AuditEventPublisher.class);
    }

    @AfterEach
    void cleanup() {
        AuditContext.clear();
        AuditFields.clear();
    }

    @Test
    void fillsContextIntoEventWithoutCallerEffort() {
        AuditContext.set(new AuditContext.Context("alice", "acme", "trace-7"));
        AuditRecorder recorder = new AuditRecorder(publisher,
                new AuditProperties() {{ setApplicationName("demo-app"); }});

        recorder.record("ORDER_CREATED", "/api/orders/O-1", "CREATE", "SUCCESS",
                Map.of("amount", "100"));

        ArgumentCaptor<AuditEvent> captor = ArgumentCaptor.forClass(AuditEvent.class);
        verify(publisher).publish(captor.capture());
        AuditEvent event = captor.getValue();
        assertThat(event.getApplication()).isEqualTo("demo-app");
        assertThat(event.getUser()).isEqualTo("alice");
        assertThat(event.getTenant()).isEqualTo("acme");
        assertThat(event.getTraceId()).isEqualTo("trace-7");
        assertThat(event.getEventType()).isEqualTo("ORDER_CREATED");
        assertThat(event.getDetails()).containsEntry("amount", "100");
        assertThat(event.getOccurredAt()).isNotBlank();
    }

    @Test
    void unknownContextFallsBackToNulls() {
        AuditRecorder recorder = new AuditRecorder(publisher, new AuditProperties());
        recorder.record("JOB_DONE", "batch-1", "CALL", "SUCCESS", null);

        ArgumentCaptor<AuditEvent> captor = ArgumentCaptor.forClass(AuditEvent.class);
        verify(publisher).publish(captor.capture());
        assertThat(captor.getValue().getDetails()).isEmpty();
        assertThat(captor.getValue().getTraceId()).isNull();
    }

    @Test
    void auditedSuccessReturnsResultAndPublishesSuccess() {
        AuditRecorder recorder = new AuditRecorder(publisher, new AuditProperties());

        String result = recorder.audited("EV", "res", "CALL", Map.of("k", "v"), () -> "done");

        assertThat(result).isEqualTo("done");
        ArgumentCaptor<AuditEvent> captor = ArgumentCaptor.forClass(AuditEvent.class);
        verify(publisher).publish(captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo("SUCCESS");
        assertThat(captor.getValue().getDetails()).containsEntry("k", "v");
    }

    @Test
    void auditedFailurePublishesFailureWithErrorThenRethrowsUnchanged() {
        AuditRecorder recorder = new AuditRecorder(publisher, new AuditProperties());

        assertThatThrownBy(() -> recorder.audited("EV", "res", "CALL", () -> {
            throw new IllegalStateException("boom");
        })).isInstanceOf(IllegalStateException.class).hasMessage("boom");

        ArgumentCaptor<AuditEvent> captor = ArgumentCaptor.forClass(AuditEvent.class);
        verify(publisher).publish(captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo("FAILURE");
        assertThat(captor.getValue().getDetails()).containsEntry("error", "IllegalStateException: boom");
    }

    @Test
    void transportFailureDoesNotMaskBusinessException() {
        AuditRecorder recorder = new AuditRecorder(publisher, new AuditProperties());
        doThrow(new RuntimeException("publisher exploded")).when(publisher).publish(any());

        assertThatThrownBy(() -> recorder.audited("EV", "res", "CALL", () -> {
            throw new IllegalStateException("boom");
        })).isInstanceOf(IllegalStateException.class).hasMessage("boom");

        // публикация падает и на SUCCESS-пути тоже — но наружу исключение не выходит
        assertThat(recorder.audited("EV2", "res", "CALL", () -> "ok")).isEqualTo("ok");
    }

    @Test
    void recordQuietlyNeverThrows() {
        AuditRecorder recorder = new AuditRecorder(publisher, new AuditProperties());
        doThrow(new RuntimeException("kafka down")).when(publisher).publish(any());

        recorder.recordQuietly("EV", "res", "CALL", "SUCCESS", Map.of());
        verify(publisher).publish(any());
    }

    @Test
    void auditFieldsAddedMidMethodReachEventDetails() {
        AuditRecorder recorder = new AuditRecorder(publisher, new AuditProperties());

        // имитация: значение появилось в середине выполнения метода
        AuditFields.addAdditionalParameter("orderId", "O-123");
        recorder.record("ORDER_CREATED", "/api/orders", "CREATE", "SUCCESS", Map.of());

        ArgumentCaptor<AuditEvent> captor = ArgumentCaptor.forClass(AuditEvent.class);
        verify(publisher).publish(captor.capture());
        assertThat(captor.getValue().getDetails()).containsEntry("orderId", "O-123");
    }

    @Test
    void explicitDetailsWinOverAuditFields() {
        AuditRecorder recorder = new AuditRecorder(publisher, new AuditProperties());

        AuditFields.addAdditionalParameter("key", "from-context");
        recorder.record("EV", "res", "CALL", "SUCCESS", Map.of("key", "explicit"));

        ArgumentCaptor<AuditEvent> captor = ArgumentCaptor.forClass(AuditEvent.class);
        verify(publisher).publish(captor.capture());
        assertThat(captor.getValue().getDetails()).containsEntry("key", "explicit");
    }

    @Test
    void auditFieldsAreConsumedExactlyOnce() {
        AuditRecorder recorder = new AuditRecorder(publisher, new AuditProperties());

        AuditFields.addAdditionalParameter("k", "v");
        recorder.record("EV1", "res", "CALL", "SUCCESS");
        recorder.record("EV2", "res", "CALL", "SUCCESS");

        ArgumentCaptor<AuditEvent> captor = ArgumentCaptor.forClass(AuditEvent.class);
        verify(publisher, org.mockito.Mockito.times(2)).publish(captor.capture());
        assertThat(captor.getAllValues().get(0).getDetails()).containsEntry("k", "v");
        assertThat(captor.getAllValues().get(1).getDetails()).doesNotContainKey("k");
    }

    @Test
    void auditFieldsSkipNullValuesAndBlankKeys() {
        AuditRecorder recorder = new AuditRecorder(publisher, new AuditProperties());

        AuditFields.addAdditionalParameter("bad", (String) null);
        AuditFields.addAdditionalParameter("  ", "blank key");
        AuditFields.addAdditionalParameter("good", "value");
        recorder.record("EV", "res", "CALL", "SUCCESS");

        ArgumentCaptor<AuditEvent> captor = ArgumentCaptor.forClass(AuditEvent.class);
        verify(publisher).publish(captor.capture());
        assertThat(captor.getValue().getDetails()).containsEntry("good", "value");
        assertThat(captor.getValue().getDetails()).doesNotContainKey("bad");
        assertThat(captor.getValue().getDetails()).doesNotContainKey("  ");
    }

    @Test
    void auditFieldsObjectOverloadUsesValueOf() {
        AuditRecorder recorder = new AuditRecorder(publisher, new AuditProperties());

        AuditFields.addAdditionalParameter("count", 42);
        recorder.record("EV", "res", "CALL", "SUCCESS");

        ArgumentCaptor<AuditEvent> captor = ArgumentCaptor.forClass(AuditEvent.class);
        verify(publisher).publish(captor.capture());
        assertThat(captor.getValue().getDetails()).containsEntry("count", "42");
    }
}
