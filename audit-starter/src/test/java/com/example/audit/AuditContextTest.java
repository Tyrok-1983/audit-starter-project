package com.example.audit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class AuditContextTest {

    @AfterEach
    void cleanup() {
        AuditContext.clear();
    }

    @Test
    void defaultContextIsUnknown() {
        assertThat(AuditContext.get()).isEqualTo(AuditContext.Context.UNKNOWN);
    }

    @Test
    void setGetClear() {
        AuditContext.set(new AuditContext.Context("alice", "acme", "trace-1"));
        AuditContext.Context ctx = AuditContext.get();
        assertThat(ctx.user()).isEqualTo("alice");
        assertThat(ctx.tenant()).isEqualTo("acme");
        assertThat(ctx.traceId()).isEqualTo("trace-1");

        AuditContext.clear();
        assertThat(AuditContext.get()).isEqualTo(AuditContext.Context.UNKNOWN);
    }

    @Test
    void captureProducesIndependentSnapshot() {
        AuditContext.set(new AuditContext.Context("bob", "corp", "t"));
        AuditContext.Context captured = AuditContext.capture();
        AuditContext.clear();
        assertThat(captured.user()).isEqualTo("bob");
        assertThat(AuditContext.get()).isEqualTo(AuditContext.Context.UNKNOWN);
    }
}
