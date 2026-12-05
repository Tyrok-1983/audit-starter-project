package com.example.audit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Fallback в локальный файл (JSON Lines). Запись синхронизирована — потокобезопасно
 * при параллельных запросах; ошибка записи инкрементирует счётчик потерь,
 * но не выбрасывается наружу (см. контракт {@link FallbackAuditStore}).
 */
public class FileFallbackAuditStore implements FallbackAuditStore {

    private final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new com.fasterxml.jackson.datatype.jsr310.JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private final Path file;
    private final AtomicLong lost = new AtomicLong();
    private final Object lock = new Object();

    public FileFallbackAuditStore(String dir) {
        this.file = Path.of(dir, "audit-fallback.jsonl");
        try {
            Files.createDirectories(file.getParent());
        } catch (IOException e) {
            // каталог недоступен: события будут считаться потерянными, счётчик это покажет
        }
    }

    @Override
    public void store(AuditEvent event, String reason) {
        try {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("reason", reason);
            row.put("eventId", event.getEventId() == null ? null : event.getEventId().toString());
            row.put("occurredAt", event.getOccurredAt());
            row.put("application", event.getApplication());
            row.put("eventType", event.getEventType());
            row.put("user", event.getUser());
            row.put("tenant", event.getTenant());
            row.put("traceId", event.getTraceId());
            row.put("resource", event.getResource());
            row.put("action", event.getAction());
            row.put("status", event.getStatus());
            row.put("details", event.getDetails());
            String line = mapper.writeValueAsString(row) + System.lineSeparator();
            synchronized (lock) {
                Files.write(file, line.getBytes(StandardCharsets.UTF_8),
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
        } catch (IOException e) {
            lost.incrementAndGet();
        }
    }

    @Override
    public long lostCount() {
        return lost.get();
    }
}
