package com.org.rjankowski.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Ćwiczenie 7-beta: obsługa błędów i Dead Letter Topic.
 */
@Configuration
public class KafkaDltConfig {

    @Value("${kafka.url}")
    private String kafkaUrl;

    // Topiki DLT (credit-card-trn-dlt, online-payment-dlt) tworzymy ręcznie w AKHQ,
    // z taką samą liczbą partycji jak topiki źródłowe (4) - recoverer pisze na tę samą partycję.

    // --- error handler: 2 ponowienia co 1 s, potem <topik>-dlt ---

    @Bean
    public DefaultErrorHandler errorHandler() {
        var recoverer = new DeadLetterPublishingRecoverer(dltTemplates(),
                (rec, ex) -> new TopicPartition(rec.topic() + "-dlt", rec.partition()));
        // 1 próba + 2 ponowienia = 3 próby; błąd deserializacji z definicji nie jest ponawiany
        return new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 2L));
    }

    /**
     * Dwa szablony, bo na DLT trafiają dwa rodzaje wartości:
     * - zepsuty JSON  -> oryginalne bajty (byte[]), wysyłamy bez zmian,
     * - błąd w logice -> obiekt SimpleTrn, wysyłamy jako JSON.
     * Kolejność ma znaczenie (LinkedHashMap): bardziej szczegółowy typ pierwszy.
     */
    private Map<Class<?>, KafkaOperations<?, ?>> dltTemplates() {
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, new KafkaTemplate<>(producerFactory(ByteArraySerializer.class)));
        templates.put(Object.class, new KafkaTemplate<>(producerFactory(JacksonJsonSerializer.class)));
        return templates;
    }

    private DefaultKafkaProducerFactory<Object, Object> producerFactory(Class<?> valueSerializer) {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaUrl);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, valueSerializer);
        return new DefaultKafkaProducerFactory<>(props);
    }

    // --- osobna fabryka dla listenera DLT: wartość czytamy jako String,
    //     bo na DLT może leżeć zarówno poprawny JSON, jak i śmieci ("abc") ---

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> dltListenerContainerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaUrl);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
        factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(props,
                new StringDeserializer(), new StringDeserializer()));
        return factory;
    }
}
