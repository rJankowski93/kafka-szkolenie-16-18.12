package com.org.rjankowski.kafka.paymentagregator;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Properties;

@Configuration
public class Config {

    @Value("${kafka.url}")
    private String kafkaUrl;

    @Value("${kafka.group-id}")
    private String groupId;

    @Value("${kafka.instance-id}")
    private String instanceId;

    @Value("${kafka.transactional-id}")
    private String transactionalId;

    /** Konsument online-payment: offsety commitujemy w transakcji producenta, nie sami. */
    @Bean(destroyMethod = "")
    public Consumer<String, OnlinePayment> paymentConsumer() {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaUrl);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, OnlinePaymentDeserializer.class);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        // static membership: po restarcie (np. kill -9) instancja wraca do grupy od razu,
        // bez czekania aż minie session.timeout.ms (45 s) zabitego członka
        properties.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, instanceId);
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        // bez MAX_POLL_RECORDS_CONFIG = 1 - cała paczka z poll() idzie w jednej transakcji
        return new KafkaConsumer<>(properties);
    }

    /**
     * Producent transakcyjny. transactional.id jest STAŁY (nie UUID): po restarcie nowa instancja
     * z tym samym id w initTransactions() przerywa niedokończoną transakcję poprzedniej
     * i odcina ją (fencing), jeśli jeszcze żyje jako "zombie".
     */
    @Bean(destroyMethod = "")
    public Producer<String, Aggregation> aggregationProducer() {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaUrl);
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, AggregationSerializer.class);
        properties.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
        KafkaProducer<String, Aggregation> producer = new KafkaProducer<>(properties);
        producer.initTransactions();
        return producer;
    }
}
