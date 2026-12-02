package com.lab.kafkaredis.kafka.model;

public record ProductChanged(long productId, String reason) {}
