package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.STREAMS_COUNTS;
import static com.lab.kafkaredis.kafka.KafkaTopics.STREAMS_TEXT;

import java.util.Arrays;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.KeyValueStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * K15 – Kafka Streams: đếm từ (word count) theo thời gian thực.
 * text → tách từ → groupBy(từ) → count (state store "word-counts") → lab.streams.wordcount
 */
@Configuration
public class K15StreamsTopology {

    public static final String STORE = "word-counts";

    @Bean
    KStream<String, String> wordCountStream(StreamsBuilder builder) {
        KStream<String, String> text = builder.stream(STREAMS_TEXT, Consumed.with(Serdes.String(), Serdes.String()));
        text.flatMapValues(line -> Arrays.asList(line.toLowerCase().split("[^\\p{L}\\p{N}]+")))
                .filter((key, word) -> !word.isBlank())
                .groupBy((key, word) -> word, Grouped.with(Serdes.String(), Serdes.String()))
                .count(Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as(STORE)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(Serdes.Long()))
                .toStream()
                .to(STREAMS_COUNTS, Produced.with(Serdes.String(), Serdes.Long()));
        return text;
    }
}
