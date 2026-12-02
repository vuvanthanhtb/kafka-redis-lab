package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.STREAMS_COUNTS;
import static com.lab.kafkaredis.kafka.KafkaTopics.STREAMS_TEXT;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;

/** K15 – Gửi văn bản vào topology, đọc kết quả qua topic output và qua Interactive Query. */
@Component
public class K15StreamsCase {

    private final KafkaTemplate<String, Object> rawKafka;
    private final StreamsBuilderFactoryBean streamsFactory;
    private final LabLog log;

    public K15StreamsCase(@Qualifier("stringKafkaTemplate") KafkaTemplate<String, Object> rawKafka,
                          StreamsBuilderFactoryBean streamsFactory, LabLog log) {
        this.rawKafka = rawKafka;
        this.streamsFactory = streamsFactory;
        this.log = log;
    }

    public Map<String, Object> send(String text) throws Exception {
        return KafkaSupport.meta(rawKafka.send(STREAMS_TEXT, text).get());
    }

    /** Interactive Query: đọc thẳng state store cục bộ của Kafka Streams. */
    public Map<String, Object> counts(int top) {
        KafkaStreams streams = streamsFactory.getKafkaStreams();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("state", streams == null ? "NOT_STARTED" : streams.state().toString());
        if (streams == null || streams.state() != KafkaStreams.State.RUNNING) {
            return out;
        }
        ReadOnlyKeyValueStore<String, Long> store = streams.store(
                StoreQueryParameters.fromNameAndType(K15StreamsTopology.STORE, QueryableStoreTypes.keyValueStore()));
        List<KeyValue<String, Long>> all = new ArrayList<>();
        try (var it = store.all()) {
            it.forEachRemaining(all::add);
        }
        Map<String, Long> topWords = new LinkedHashMap<>();
        all.stream().sorted(Comparator.comparing((KeyValue<String, Long> kv) -> kv.value).reversed())
                .limit(top).forEach(kv -> topWords.put(kv.key, kv.value));
        out.put("distinctWords", all.size());
        out.put("top", topWords);
        return out;
    }

    @KafkaListener(id = "k15-wordcount", topics = STREAMS_COUNTS, groupId = "lab-wordcount",
            properties = "value.deserializer=org.apache.kafka.common.serialization.LongDeserializer")
    public void onCount(ConsumerRecord<String, Long> rec) {
        log.add("kafka.k15", "'%s' = %d", rec.key(), rec.value());
    }
}
