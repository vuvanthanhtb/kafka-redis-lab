package com.lab.kafkaredis.kafka.model;

import java.time.Instant;

/** Sự kiện có id duy nhất, dùng cho consumer idempotent (Kafka + Redis). */
public record DomainEvent(String eventId, String account, long amount, Instant at) {}
