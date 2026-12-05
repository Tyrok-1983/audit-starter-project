package com.example.audit;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Fallback в локальный файл (JSON Lines) с ротацией и retry-записью.
 *
 * Гарантии:
 * - активный файл ограничен по размеру (audit.fallback.max-file-size-bytes);
 *   при превышении текущий файл переименовывается с меткой времени,
 *   старейшие ротированные файлы удаляются сверх audit.fallback.max-rotated-files;
 * - неудачная запись повторяется (audit.fallback.write-retries) с паузой;
 *   если не удалось даже после повторов — инкрементируется счётчик потерь и метрика
 *   audit.lost; исключение наружу не выбрасывается (контракт {@link FallbackAuditStore});
 * - события, застрявшие в файле из-за недоступности брокера, можно вернуть
 *   в транспорт через {@link FallbackRestorer} (методы readForRestore/removeFromRestore).
 *
 * Запись и ротация синхронизированы — потокобезопасно при параллельных запросах.
 */
@Slf4j
public class FileFallbackAuditStore implements FallbackAuditStore {

    private static final Pattern ROTATED_NAME = Pattern.compile("audit-fallback-(\\d{8}T\\d{6}\\.\\d{3}Z(?:_\\d+)?)\\.jsonl");
    private static final DateTimeFormatter STAMP =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss.SSS'Z'").withZone(ZoneOffset.UTC);

    private final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new com.fasterxml.jackson.datatype.jsr310.JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            // restore читает файлы, которые могли быть записаны другой версией: лишние поля — не ошибка
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    private final Path file;
    private final long maxFileSizeBytes;
    private final int maxRotatedFiles;
    private final int writeRetries;
    private final AuditMetrics metrics;
    private final AtomicLong lost = new AtomicLong();
    private final Object lock = new Object();

    public FileFallbackAuditStore(String dir) {
        this(dir, null, null);
    }

    /** Основной конструктор: настройки ротации/retry из properties, метрики опциональны. */
    public FileFallbackAuditStore(String dir, AuditProperties.Fallback fallbackProps, AuditMetrics metrics) {
        this.file = Path.of(dir, "audit-fallback.jsonl");
        this.maxFileSizeBytes = fallbackProps == null ? 10 * 1024 * 1024 : fallbackProps.getMaxFileSizeBytes();
        this.maxRotatedFiles = fallbackProps == null ? 5 : fallbackProps.getMaxRotatedFiles();
        this.writeRetries = fallbackProps == null ? 2 : Math.max(0, fallbackProps.getWriteRetries());
        this.metrics = metrics;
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
                rotateIfNeeded();
                boolean written = false;
                IOException last = null;
                for (int attempt = 0; attempt <= writeRetries && !written; attempt++) {
                    try {
                        Files.write(file, line.getBytes(StandardCharsets.UTF_8),
                                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                        written = true;
                    } catch (IOException e) {
                        last = e;
                        if (attempt < writeRetries) {
                            try {
                                Thread.sleep(50);
                            } catch (InterruptedException ie) {
                                Thread.currentThread().interrupt();
                                break;
                            }
                        }
                    }
                }
                if (!written) {
                    lost.incrementAndGet();
                    if (metrics != null) metrics.lost("io-error");
                    if (last != null) {
                        // причина видна в логах, но бизнес-поток не роняем — контракт fail-safe
                        log.debug("Аудит: fallback-запись не удалась после {} попыток: {}", writeRetries + 1, last.getMessage());
                    }
                    return;
                }
                if (metrics != null) metrics.fallbackWritten(reason);
            }
        } catch (IOException e) {
            lost.incrementAndGet();
            if (metrics != null) metrics.lost("io-error");
        }
    }

    /** Ротация: если активный файл превысил лимит — переименовать и удалить старейшие. */
    private void rotateIfNeeded() throws IOException {
        if (!Files.exists(file) || Files.size(file) < maxFileSizeBytes) return;
        String stamp = STAMP.format(Instant.now());
        Path rotated = file.resolveSibling("audit-fallback-" + stamp + ".jsonl");
        for (int n = 1; Files.exists(rotated); n++) {
            rotated = file.resolveSibling("audit-fallback-" + stamp + "_" + n + ".jsonl");
        }
        Files.move(file, rotated);
        List<Path> rotatedFiles = rotatedFiles();
        for (int i = 0; i < rotatedFiles.size() - maxRotatedFiles; i++) {
            try {
                Files.deleteIfExists(rotatedFiles.get(i));
            } catch (IOException ignored) {
                // удалить не удалось — не критично, попробуем в следующую ротацию
            }
        }
    }

    private List<Path> rotatedFiles() throws IOException {
        try (Stream<Path> listing = Files.list(file.getParent())) {
            List<Path> result = new ArrayList<>();
            listing.filter(p -> ROTATED_NAME.matcher(p.getFileName().toString()).matches()).forEach(result::add);
            result.sort(Comparator.comparing(FileFallbackAuditStore::rotationOrderKey)); // метка + суффикс — хронологический порядок
            return result;
        }
    }

    private static String rotationOrderKey(Path p) {
        String name = p.getFileName().toString();
        String ts = name.substring("audit-fallback-".length(), name.length() - ".jsonl".length());
        int u = ts.indexOf('_');
        return u < 0 ? ts + "~0" : ts.substring(0, u) + "~" + ts.substring(u + 1);
    }

    @Override
    public long lostCount() {
        return lost.get();
    }

    /** Прочитать застрявшие события для восстановления (все файлы fallback, до limit). */
    public List<AuditEvent> readForRestore(int limit) {
        List<AuditEvent> events = new ArrayList<>();
        synchronized (lock) {
            try {
                List<Path> all = new ArrayList<>(rotatedFiles());
                if (Files.exists(file)) all.add(file);
                for (Path p : all) {
                    for (String line : Files.readAllLines(p, StandardCharsets.UTF_8)) {
                        if (events.size() >= limit) return events;
                        if (line.isBlank()) continue;
                        try {
                            var node = mapper.readTree(line);
                            if (node instanceof com.fasterxml.jackson.databind.node.ObjectNode obj) {
                                obj.remove("reason"); // служебное поле fallback, в событие не входит
                            }
                            events.add(mapper.treeToValue(node, AuditEvent.class));
                        } catch (Exception ignore) {
                            // битая строка не должна останавливать восстановление остальных
                        }
                    }
                }
            } catch (IOException ignore) {
                // прочитать не удалось — вернём то, что успели
            }
        }
        return events;
    }

    /** Удалить из fallback-файлов события, успешно возвращённые в транспорт. */
    public void removeFromRestore(Set<String> eventIds) {
        if (eventIds == null || eventIds.isEmpty()) return;
        synchronized (lock) {
            try {
                List<Path> all = new ArrayList<>(rotatedFiles());
                if (Files.exists(file)) all.add(file);
                for (Path p : all) {
                    List<String> original = Files.readAllLines(p, StandardCharsets.UTF_8);
                    List<String> kept = new ArrayList<>();
                    for (String line : original) {
                        boolean drop = false;
                        if (!line.isBlank()) {
                            try {
                                String id = mapper.readTree(line).path("eventId").asText(null);
                                drop = id != null && eventIds.contains(id);
                            } catch (Exception ignore) {
                                // битую строку не трогаем
                            }
                        }
                        if (!drop) kept.add(line);
                    }
                    if (kept.size() != original.size()) {
                        Files.write(p, kept, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
                    }
                }
            } catch (IOException ignored) {
                // не получилось — события останутся в файле до следующего цикла
            }
        }
    }

    /** Есть ли застрявшие события (для restorer и тестов). */
    public boolean hasRestorable() {
        List<AuditEvent> any = readForRestore(1);
        return !any.isEmpty();
    }
}
