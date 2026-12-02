package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.PAYMENTS;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;
import com.lab.kafkaredis.kafka.model.PaymentEvent;

/**
 * K09 – Retry KHÔNG chặn bằng retry topic (@RetryableTopic).
 * Message lỗi được chuyển sang lab.payments-retry-0 (chờ 1s), -retry-1 (2s), -retry-2 (4s)
 * rồi lab.payments-dlt. Partition gốc không bị giữ lại, các message khác vẫn chạy tiếp.
 */
@Component
public class K09RetryTopicCase {

    private final KafkaTemplate<String, Object> kafka;
    private final LabLog log;
    private final Map<String, Integer> attempts = new ConcurrentHashMap<>();

    public K09RetryTopicCase(KafkaTemplate<String, Object> kafka, LabLog log) {
        this.kafka = kafka;
        this.log = log;
    }

    public Map<String, Object> pay(BigDecimal amount, int failTimes) throws Exception {
        var event = new PaymentEvent("pay-" + UUID.randomUUID().toString().substring(0, 6), amount, failTimes);
        kafka.send(PAYMENTS, event.paymentId(), event).get();
        return Map.of("payment", event, "expect", failTimes < 0 ? "DLT ngay (lỗi không retry)"
                : failTimes >= 4 ? "hết 4 lần → DLT" : "thành công ở lần " + (failTimes + 1));
    }

    @RetryableTopic(
            attempts = "4",
            backOff = @BackOff(delay = 1000, multiplier = 2.0),
            kafkaTemplate = "kafkaTemplate",
            exclude = IllegalArgumentException.class,
            dltStrategy = DltStrategy.FAIL_ON_ERROR,
            numPartitions = "1",
            replicationFactor = "1")
    @KafkaListener(id = "k09-payments", topics = PAYMENTS, groupId = "lab-payments")
    public void onPayment(PaymentEvent payment, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        int attempt = attempts.merge(payment.paymentId(), 1, Integer::sum);
        log.add("kafka.k09", "%s lần %d trên topic %s", payment.paymentId(), attempt, topic);
        if (payment.failTimes() < 0) {
            throw new IllegalArgumentException("thẻ bị từ chối – không retry");
        }
        if (attempt <= payment.failTimes()) {
            throw new IllegalStateException("cổng thanh toán timeout");
        }
        log.add("kafka.k09", "%s THÀNH CÔNG ở lần %d", payment.paymentId(), attempt);
    }

    @DltHandler
    public void onDlt(PaymentEvent payment, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        log.add("kafka.k09.dlt", "%s vào DLT (%s) sau %d lần", payment.paymentId(), topic,
                attempts.getOrDefault(payment.paymentId(), 0));
    }
}
