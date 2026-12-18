package com.org.rjankowski.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Ćwiczenie 7-beta: odczyt DLT. Przyczyna błędu siedzi w nagłówkach dodanych
 * przez DeadLetterPublishingRecoverer.
 */
@Component
public class DltListener {

    @KafkaListener(topics = {"credit-card-trn-dlt", "online-payment-dlt"},
            groupId = "transaction-verificator-dlt",
            containerFactory = "dltListenerContainerFactory")
    public void listen(ConsumerRecord<String, String> rec) {
        System.out.println("DLT <- " + header(rec, KafkaHeaders.DLT_ORIGINAL_TOPIC)
                + " [partycja " + rec.partition() + ", klucz " + rec.key() + "]");
        System.out.println("  wartość:  " + rec.value());
        System.out.println("  wyjątek:  " + header(rec, KafkaHeaders.DLT_EXCEPTION_FQCN));
        System.out.println("  przyczyna: " + header(rec, KafkaHeaders.DLT_EXCEPTION_MESSAGE));
    }

    private static String header(ConsumerRecord<?, ?> rec, String name) {
        Header h = rec.headers().lastHeader(name);
        return h == null ? "-" : new String(h.value(), StandardCharsets.UTF_8);
    }
}
