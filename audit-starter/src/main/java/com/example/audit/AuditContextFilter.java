package com.example.audit;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.MDC;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.UUID;

/**
 * Перехватывает HTTP-запрос и заполняет {@link AuditContext}:
 * user/tenant — из заголовков X-User и X-Tenant (в реальном приложении их кладёт
 * шлюз после аутентификации), traceId — из MDC, заголовка X-Trace-Id или генерируется.
 * Контекст и накопитель {@link AuditFields} гарантированно очищаются в finally —
 * утечки между запросами нет: даже если событие так и не было опубликовано,
 * параметры, добавленные через {@link AuditFields#addAdditionalParameter},
 * не «залежатся» в потоке пула и не попадут в чужое событие.
 */
public class AuditContextFilter extends OncePerRequestFilter {

    public static final String TRACE_HEADER = "X-Trace-Id";
    public static final String USER_HEADER = "X-User";
    public static final String TENANT_HEADER = "X-Tenant";
    public static final String MDC_TRACE_KEY = "traceId";

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain chain) throws ServletException, IOException {
        String traceId = firstNonBlank(
                MDC.get(MDC_TRACE_KEY),
                request.getHeader(TRACE_HEADER),
                UUID.randomUUID().toString());
        AuditContext.set(new AuditContext.Context(
                request.getHeader(USER_HEADER),
                request.getHeader(TENANT_HEADER),
                traceId));
        try {
            chain.doFilter(request, response);
        } finally {
            AuditContext.clear();
            AuditFields.clear(); // запрос уносит накопитель за собой всегда
        }
    }

    private static String firstNonBlank(String... values) {
        for (String v : values) {
            if (v != null && !v.isBlank()) {
                return v;
            }
        }
        return null;
    }
}
