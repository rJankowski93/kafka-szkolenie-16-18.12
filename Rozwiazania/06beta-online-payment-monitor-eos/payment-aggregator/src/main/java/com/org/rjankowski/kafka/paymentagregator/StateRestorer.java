package com.org.rjankowski.kafka.paymentagregator;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Odtwarza stan agregatów z kompaktowanego topiku payment-aggregation.
 * Czyta od początku do końca (read_committed), bez grupy konsumentów - przez assign().
 */
@Component
public class StateRestorer {

    @Value("${kafka.url}")
    private String kafkaUrl;

    @Value("${kafka.aggregation-topic}")
    private String aggregationTopic;

    public void restore() {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaUrl);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, AggregationDeserializer.class);
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        // tylko zatwierdzone agregaty - te z przerwanych transakcji pomijamy
        properties.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        try (KafkaConsumer<String, Aggregation> consumer = new KafkaConsumer<>(properties)) {
            List<TopicPartition> partitions = consumer.partitionsFor(aggregationTopic).stream()
                    .map(p -> new TopicPartition(aggregationTopic, p.partition()))
                    .toList();
            if (partitions.isEmpty()) {
                throw new IllegalStateException("Brak topiku " + aggregationTopic + " - utwórz go w AKHQ (4 partycje, compact)");
            }
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            // przy read_committed endOffsets zwraca LSO (last stable offset) - koniec zatwierdzonych danych
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions);

            long records = 0;
            while (partitions.stream().anyMatch(tp -> consumer.position(tp) < endOffsets.get(tp))) {
                for (ConsumerRecord<String, Aggregation> record : consumer.poll(Duration.ofMillis(500))) {
                    if (record.value() == null) {
                        DbInMemory.aggregations.remove(record.key());
                    } else {
                        DbInMemory.aggregations.put(record.key(), record.value());
                    }
                    records++;
                }
            }
            System.out.println("Odtworzono stan z " + aggregationTopic + ": " + records + " rekordów, "
                    + DbInMemory.aggregations.size() + " klientów -> " + DbInMemory.aggregations);
        }
    }
}
