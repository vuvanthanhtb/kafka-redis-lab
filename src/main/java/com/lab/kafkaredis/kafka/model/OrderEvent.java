package com.lab.kafkaredis.kafka.model;

import java.math.BigDecimal;
import java.time.Instant;

/** Sự kiện đơn hàng. Key Kafka = customerId để mọi đơn của cùng khách vào cùng partition (giữ thứ tự). */
public record OrderEvent(String orderId, String customerId, int seq, BigDecimal amount, Priority priority, Instant createdAt) {

    public enum Priority { LOW, NORMAL, HIGH }
}
