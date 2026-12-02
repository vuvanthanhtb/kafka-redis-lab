package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.*;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultAfterRollbackProcessor;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.GenericMessageListenerContainer;
import org.springframework.kafka.listener.adapter.RecordFilterStrategy;
import org.springframework.kafka.requestreply.ReplyingKafkaTemplate;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.util.backoff.FixedBackOff;

import com.lab.kafkaredis.common.LabLog;
import com.lab.kafkaredis.kafka.model.OrderEvent;

@Configuration
@EnableKafkaStreams
public class KafkaConfig {

    // ─────────────────────────── Topic (KafkaAdmin tự tạo khi khởi động) ───────────────────────────

    @Bean
    KafkaAdmin.NewTopics labTopics() {
        return new KafkaAdmin.NewTopics(
                TopicBuilder.name(BASIC).partitions(3).build(),
                TopicBuilder.name(ORDERS).partitions(3).build(),
                TopicBuilder.name(HEADERS).partitions(1).build(),
                TopicBuilder.name(BROADCAST).partitions(3).build(),
                TopicBuilder.name(BATCH).partitions(3).build(),
                TopicBuilder.name(MANUAL_ACK).partitions(1).build(),
                TopicBuilder.name(RETRY).partitions(1).build(),
                TopicBuilder.name(RETRY_DLT).partitions(1).build(),
                TopicBuilder.name(PAYMENTS).partitions(1).build(),
                TopicBuilder.name(TX).partitions(1).build(),
                TopicBuilder.name(TX_IN).partitions(1).build(),
                TopicBuilder.name(TX_OUT).partitions(1).build(),
                TopicBuilder.name(RPC_REQUEST).partitions(1).build(),
                TopicBuilder.name(RPC_REPLY).partitions(1).build(),
                TopicBuilder.name(FILTER).partitions(1).build(),
                TopicBuilder.name(NOTIFICATIONS).partitions(1).build(),
                TopicBuilder.name(REPLAY).partitions(1).build(),
                TopicBuilder.name(STREAMS_TEXT).partitions(1).build(),
                TopicBuilder.name(STREAMS_COUNTS).partitions(1).build(),
                // topic nén log: chỉ giữ bản ghi mới nhất cho mỗi key, value null = xoá (tombstone)
                TopicBuilder.name(COMPACTED).partitions(1).compact()
                        .config(TopicConfig.SEGMENT_MS_CONFIG, "10000")
                        .config(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, "0.01")
                        .config(TopicConfig.DELETE_RETENTION_MS_CONFIG, "10000")
                        .build(),
                TopicBuilder.name(IDEMPOTENT).partitions(1).build(),
                TopicBuilder.name(PRODUCT_CHANGED).partitions(1).build(),
                TopicBuilder.name(PAGEVIEWS).partitions(3).build());
    }

    // ─────────────────────────── Producer ───────────────────────────

    /** Producer mặc định: JSON, idempotent, acks=all (xem application.yml). */
    @Bean
    @Primary
    ProducerFactory<String, Object> producerFactory(KafkaProperties properties) {
        return new DefaultKafkaProducerFactory<>(properties.buildProducerProperties());
    }

    @Bean
    @Primary
    KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    /** Producer giao dịch (transactional.id = lab-tx-N) cho case K10. */
    @Bean
    ProducerFactory<String, Object> txProducerFactory(KafkaProperties properties) {
        DefaultKafkaProducerFactory<String, Object> pf =
                new DefaultKafkaProducerFactory<>(properties.buildProducerProperties());
        pf.setTransactionIdPrefix("lab-tx-");
        return pf;
    }

    @Bean
    KafkaTemplate<String, Object> txKafkaTemplate(@Qualifier("txProducerFactory") ProducerFactory<String, Object> pf) {
        return new KafkaTemplate<>(pf);
    }

    @Bean
    KafkaTransactionManager<String, Object> kafkaTransactionManager(
            @Qualifier("txProducerFactory") ProducerFactory<String, Object> pf) {
        return new KafkaTransactionManager<>(pf);
    }

    /** Gửi chuỗi thô (không JSON) – dùng cho Kafka Streams và để tạo "poison pill". */
    @Bean
    KafkaTemplate<String, Object> stringKafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        return new KafkaTemplate<>(producerFactory,
                Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class));
    }

    // ─────────────────────────── Xử lý lỗi: retry chặn + Dead Letter Topic ───────────────────────────

    /**
     * Lỗi trong listener: thử lại 2 lần (mỗi lần cách 500ms) rồi đẩy sang {@code <topic>.DLT}.
     * Lỗi "không thể sửa bằng retry" (dữ liệu sai, deserialize hỏng) đi thẳng DLT.
     * Spring Boot tự gắn bean CommonErrorHandler này vào mọi factory dùng configurer.
     */
    @Bean
    CommonErrorHandler labErrorHandler(KafkaTemplate<String, Object> kafkaTemplate,
                                       ProducerFactory<String, Object> producerFactory) {
        // bản ghi deserialize hỏng có value là byte[] gốc → gửi nguyên byte, không bọc JSON
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, new KafkaTemplate<>(producerFactory,
                Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class)));
        templates.put(Object.class, kafkaTemplate);
        var recoverer = new DeadLetterPublishingRecoverer(templates,
                (ConsumerRecord<?, ?> rec, Exception ex) -> new TopicPartition(rec.topic() + ".DLT", -1));
        var handler = new DefaultErrorHandler(recoverer, new FixedBackOff(500L, 2L));
        handler.addNotRetryableExceptions(IllegalArgumentException.class, DeserializationException.class);
        return handler;
    }

    // ─────────────────────────── Listener container factory ───────────────────────────

    private static ConcurrentKafkaListenerContainerFactory<Object, Object> newFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer, ConsumerFactory<Object, Object> cf) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, cf);
        return factory;
    }

    /** Factory mặc định cho @KafkaListener; có reply template để dùng @SendTo (request-reply). */
    @Bean
    ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> consumerFactory,
            KafkaTemplate<String, Object> kafkaTemplate) {
        var factory = newFactory(configurer, consumerFactory);
        factory.setReplyTemplate(kafkaTemplate);
        return factory;
    }

    /** Commit offset thủ công: listener tự gọi ack.acknowledge() / ack.nack(...). */
    @Bean
    ConcurrentKafkaListenerContainerFactory<Object, Object> manualAckFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> consumerFactory) {
        var factory = newFactory(configurer, consumerFactory);
        factory.getContainerProperties().setAckMode(AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    /**
     * Exactly-once "consume → process → produce": offset của consumer được commit
     * trong cùng transaction Kafka với các message gửi đi.
     */
    @Bean
    ConcurrentKafkaListenerContainerFactory<Object, Object> eosFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> consumerFactory,
            KafkaTransactionManager<String, Object> kafkaTransactionManager,
            LabLog labLog) {
        var factory = newFactory(configurer, consumerFactory);
        factory.getContainerProperties().setKafkaAwareTransactionManager(kafkaTransactionManager);
        // Bỏ CommonErrorHandler (DLT) ở factory này: nếu error handler "phục hồi" bản ghi thì transaction
        // được COMMIT, kéo theo cả message gửi ra ở lần thử lỗi. Không có error handler → lỗi làm rollback.
        factory.setCommonErrorHandler(null);
        // container có transaction dùng AfterRollbackProcessor thay cho CommonErrorHandler:
        // rollback → đọc lại bản ghi, sau 3 lần thất bại thì bỏ qua (ghi log)
        factory.setAfterRollbackProcessor(new DefaultAfterRollbackProcessor<>(
                (rec, ex) -> labLog.add("kafka.k10.eos", "bỏ qua offset %d sau 3 lần rollback: %s",
                        rec.offset(), ex.getMessage()),
                new FixedBackOff(500L, 2L)));
        return factory;
    }

    /** Bộ lọc dùng ở case K12: trả về true = BỎ QUA bản ghi (không gọi listener). */
    @Bean
    RecordFilterStrategy<Object, Object> lowPriorityFilter() {
        return rec -> rec.value() instanceof OrderEvent o && o.priority() == OrderEvent.Priority.LOW;
    }

    // ─────────────────────────── Request-Reply ───────────────────────────

    @Bean
    @SuppressWarnings({"unchecked", "rawtypes"})
    ReplyingKafkaTemplate<String, Object, Object> replyingKafkaTemplate(
            ProducerFactory<String, Object> producerFactory,
            ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaListenerContainerFactory) {
        ConcurrentMessageListenerContainer<Object, Object> replies =
                kafkaListenerContainerFactory.createContainer(RPC_REPLY);
        replies.getContainerProperties().setGroupId("lab-rpc-client");
        replies.setAutoStartup(false); // ReplyingKafkaTemplate tự start container khi khởi động
        var template = new ReplyingKafkaTemplate<String, Object, Object>(producerFactory,
                (GenericMessageListenerContainer) replies);
        template.setDefaultReplyTimeout(Duration.ofSeconds(10));
        return template;
    }
}
