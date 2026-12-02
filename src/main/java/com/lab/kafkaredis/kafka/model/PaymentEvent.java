package com.lab.kafkaredis.kafka.model;

import java.math.BigDecimal;

/**
 * Thanh toán. {@code failTimes}: số lần cổng thanh toán giả lập lỗi tạm thời trước khi thành công
 * (dùng để quan sát retry topic). {@code failTimes < 0} = lỗi vĩnh viễn, đi thẳng DLT.
 */
public record PaymentEvent(String paymentId, BigDecimal amount, int failTimes) {}
