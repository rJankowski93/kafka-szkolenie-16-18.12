package com.org.rjankowski.kafka;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;


@Service
public class TrnVerificatorService {

    // 7-beta: transakcje powyżej limitu kończą się wyjątkiem -> ponowienia -> DLT
    private static final double TRN_LIMIT = 50_000;

    private final KafkaTemplate<String, SimpleTrn> kafkaTemplate;

    public TrnVerificatorService(KafkaTemplate<String, SimpleTrn> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @Value("${kafka.trn-to-verification-topic}")
    private String trnTOVerificationTopic;

    @KafkaListener(topics = {"credit-card-trn", "online-payment"}, groupId = "transaction-verificator")
    public void listen(SimpleTrn trn) {
        System.out.println("Trn for clientId: " + trn.clientId + " and value: " + trn.value);

        if (trn.value > TRN_LIMIT) {
            System.out.println("  -> limit przekroczony, rzucam wyjątek");
            throw new TrnLimitExceededException(trn);
        }

        kafkaTemplate.send(trnTOVerificationTopic, trn);
    }

}
