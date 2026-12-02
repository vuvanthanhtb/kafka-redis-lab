package com.lab.kafkaredis.kafka;

/** Tên topic dùng trong lab. Mỗi case một topic để dễ quan sát trên Kafka UI. */
public final class KafkaTopics {

    public static final String BASIC = "lab.basic";
    public static final String ORDERS = "lab.orders";
    public static final String HEADERS = "lab.headers";
    public static final String BROADCAST = "lab.broadcast";
    public static final String BATCH = "lab.batch";
    public static final String MANUAL_ACK = "lab.manual-ack";
    public static final String RETRY = "lab.retry";
    public static final String RETRY_DLT = "lab.retry.DLT";
    public static final String PAYMENTS = "lab.payments";
    public static final String TX = "lab.tx";
    public static final String TX_IN = "lab.tx.in";
    public static final String TX_OUT = "lab.tx.out";
    public static final String RPC_REQUEST = "lab.rpc.request";
    public static final String RPC_REPLY = "lab.rpc.reply";
    public static final String FILTER = "lab.filter";
    public static final String NOTIFICATIONS = "lab.notifications";
    public static final String REPLAY = "lab.replay";
    public static final String STREAMS_TEXT = "lab.streams.text";
    public static final String STREAMS_COUNTS = "lab.streams.wordcount";
    public static final String COMPACTED = "lab.compacted";
    public static final String IDEMPOTENT = "lab.idempotent";
    public static final String PRODUCT_CHANGED = "lab.product-changed";
    public static final String PAGEVIEWS = "lab.pageviews";

    private KafkaTopics() {}
}
