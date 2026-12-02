package com.lab.kafkaredis.kafka.model;

import java.math.BigDecimal;

public record QuoteReply(String symbol, int quantity, BigDecimal unitPrice, BigDecimal total, String servedBy) {}
