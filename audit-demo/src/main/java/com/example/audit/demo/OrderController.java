package com.example.audit.demo;

import com.example.audit.AuditFields;
import com.example.audit.Audited;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Демо: аннотация @Audited на бизнес-методе — и аудит работает сам.
 * При падении метода событие FAILURE уходит в Kafka с именем метода и текстом ошибки,
 * а клиент получает свой честный ответ (400/404), а не «ошибку аудита».
 */
@Slf4j
@RestController
@RequestMapping("/api/orders")
class OrderController {

    private final Map<String, Map<String, Object>> orders = new ConcurrentHashMap<>();

    @Audited(eventType = "ORDER_CREATED", action = "CREATE")
    @PostMapping
    ResponseEntity<Map<String, Object>> create(@RequestBody Map<String, Object> order) {
        Object amount = order.get("amount");
        if (amount == null || !(amount instanceof Number n) || n.doubleValue() <= 0) {
            throw new IllegalArgumentException("amount must be positive");
        }
        String orderId = "O-" + UUID.randomUUID();
        AuditFields.addAdditionalParameter("orderId", orderId); // значение известно в середине метода
        orders.put(orderId, order);
        return ResponseEntity.accepted().body(Map.of("orderId", orderId));
    }

    @Audited(eventType = "ORDER_READ", action = "READ", resourceType = "/api/orders")
    @GetMapping("/{id}")
    ResponseEntity<Map<String, Object>> get(@PathVariable String id) {
        Map<String, Object> order = orders.get(id);
        if (order == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "order not found: " + id);
        }
        AuditFields.addAdditionalParameter("orderId", id);
        return ResponseEntity.ok(order);
    }

    @ResponseStatus(HttpStatus.BAD_REQUEST)
    @ExceptionHandler(IllegalArgumentException.class)
    Map<String, Object> onInvalidInput(IllegalArgumentException ex) {
        return Map.of("error", ex.getMessage() == null ? "invalid request" : ex.getMessage());
    }
}
