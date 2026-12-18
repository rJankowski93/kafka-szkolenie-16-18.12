package com.org.rjankowski.kafka.paymentagregator;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.OutOfOrderSequenceException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * consume -> transform -> produce w jednej transakcji:
 * nowe agregaty na payment-aggregation + offsety online-payment są zatwierdzane razem albo wcale.
 */
@Component
@RequiredArgsConstructor
public class KafkaListener {

    private final Consumer<String, OnlinePayment> paymentConsumer;
    private final Producer<String, Aggregation> aggregationProducer;
    private final StateRestorer stateRestorer;

    @Value("${kafka.online-payment-topic}")
    private String onlinePaymentTopic;

    @Value("${kafka.aggregation-topic}")
    private String aggregationTopic;

    /** Symulacja awarii: co N-ta transakcja kończy się wyjątkiem przed commitem (0 = wyłączone). */
    @Value("${aggregator.fail-every-n-transactions:0}")
    private int failEveryNTransactions;

    private long transactionCounter = 0;

    @Async
    public void listen() {
        // 1. najpierw stan, dopiero potem nowe płatności
        stateRestorer.restore();

        paymentConsumer.subscribe(List.of(onlinePaymentTopic));
        while (true) {
            ConsumerRecords<String, OnlinePayment> records = paymentConsumer.poll(Duration.ofMillis(1000));
            if (records.isEmpty()) {
                continue;
            }
            processInTransaction(records);
        }
    }

    private void processInTransaction(ConsumerRecords<String, OnlinePayment> records) {
        // kopia robocza: zmiany trafią do DbInMemory dopiero po commitTransaction()
        Map<String, Aggregation> changed = new HashMap<>();
        try {
            aggregationProducer.beginTransaction();
            for (ConsumerRecord<String, OnlinePayment> record : records) {
                String clientId = record.key();
                Aggregation current = changed.getOrDefault(clientId,
                        DbInMemory.aggregations.getOrDefault(clientId, Aggregation.EMPTY));
                Aggregation updated = current.add(record.value().getValue());
                changed.put(clientId, updated);
                aggregationProducer.send(new ProducerRecord<>(aggregationTopic, clientId, updated));
            }

            simulateFailureIfConfigured();

            aggregationProducer.sendOffsetsToTransaction(nextOffsets(records), paymentConsumer.groupMetadata());
            aggregationProducer.commitTransaction();

            DbInMemory.aggregations.putAll(changed);
            System.out.println("COMMIT: " + records.count() + " płatności, zmienione agregaty: " + changed);
        } catch (ProducerFencedException | OutOfOrderSequenceException | AuthorizationException e) {
            // błędy krytyczne: producent nie nadaje się do dalszej pracy
            aggregationProducer.close();
            throw e;
        } catch (RuntimeException e) {
            System.out.println("ABORT: " + e.getMessage() + " -> cofam " + records.count() + " płatności");
            aggregationProducer.abortTransaction();
            rewind(records);
            // DbInMemory nietknięte - zmiany były tylko w "changed"
        }
    }

    /** Offsety do zatwierdzenia = offset ostatniego przetworzonego rekordu + 1 (dla każdej partycji). */
    private Map<TopicPartition, OffsetAndMetadata> nextOffsets(ConsumerRecords<String, OnlinePayment> records) {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        for (TopicPartition partition : records.partitions()) {
            List<ConsumerRecord<String, OnlinePayment>> partitionRecords = records.records(partition);
            long lastOffset = partitionRecords.get(partitionRecords.size() - 1).offset();
            offsets.put(partition, new OffsetAndMetadata(lastOffset + 1));
        }
        return offsets;
    }

    /** Cofnięcie konsumenta do pierwszego rekordu paczki = do ostatnio zatwierdzonego offsetu. */
    private void rewind(ConsumerRecords<String, OnlinePayment> records) {
        for (TopicPartition partition : records.partitions()) {
            paymentConsumer.seek(partition, records.records(partition).get(0).offset());
        }
    }

    private void simulateFailureIfConfigured() {
        transactionCounter++;
        if (failEveryNTransactions > 0 && transactionCounter % failEveryNTransactions == 0) {
            throw new IllegalStateException("Symulowana awaria przed commitTransaction() (transakcja nr " + transactionCounter + ")");
        }
    }
}
