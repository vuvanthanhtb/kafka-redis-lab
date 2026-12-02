package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.NOTIFICATIONS;

import java.util.Map;

import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;
import com.lab.kafkaredis.kafka.model.Notification;

/**
 * K13 – Nhiều kiểu message trên một topic: @KafkaListener ở mức class + @KafkaHandler theo kiểu.
 * Kiểu được xác định nhờ header __TypeId__ do JacksonJsonSerializer thêm vào.
 */
@Component
@KafkaListener(id = "k13-notifications", topics = NOTIFICATIONS, groupId = "lab-notifications")
public class K13MultiTypeCase {

    private final KafkaTemplate<String, Object> kafka;
    private final LabLog log;

    public K13MultiTypeCase(KafkaTemplate<String, Object> kafka, LabLog log) {
        this.kafka = kafka;
        this.log = log;
    }

    public Map<String, Object> send() {
        kafka.send(NOTIFICATIONS, new Notification.Email("a@example.com", "Chào mừng"));
        kafka.send(NOTIFICATIONS, new Notification.Sms("0900000000", "Mã OTP 123456"));
        kafka.send(NOTIFICATIONS, new Notification.Push("device-1", "Có khuyến mãi"));
        kafka.flush();
        return Map.of("sent", 3, "expect", "Email → handler email, Sms → handler sms, Push → handler mặc định");
    }

    @KafkaHandler
    public void email(Notification.Email email) {
        log.add("kafka.k13", "EMAIL tới %s: %s", email.to(), email.subject());
    }

    @KafkaHandler
    public void sms(Notification.Sms sms) {
        log.add("kafka.k13", "SMS tới %s: %s", sms.phone(), sms.text());
    }

    @KafkaHandler(isDefault = true)
    public void other(Object payload) {
        log.add("kafka.k13", "handler mặc định nhận %s", payload);
    }
}
