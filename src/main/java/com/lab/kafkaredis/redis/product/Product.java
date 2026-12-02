package com.lab.kafkaredis.redis.product;

import java.math.BigDecimal;
import java.time.Instant;

public record Product(long id, String name, BigDecimal price, Instant updatedAt) {}
