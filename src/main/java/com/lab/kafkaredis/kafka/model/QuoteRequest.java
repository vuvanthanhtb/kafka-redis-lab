package com.lab.kafkaredis.kafka.model;

public record QuoteRequest(String symbol, int quantity) {}
