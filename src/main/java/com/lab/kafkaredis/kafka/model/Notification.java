package com.lab.kafkaredis.kafka.model;

/** Nhiều kiểu message trên cùng một topic; consumer chọn handler theo header kiểu (__TypeId__). */
public sealed interface Notification permits Notification.Email, Notification.Sms, Notification.Push {

    record Email(String to, String subject) implements Notification {}

    record Sms(String phone, String text) implements Notification {}

    record Push(String deviceId, String title) implements Notification {}
}
