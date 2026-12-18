package com.org.rjankowski.kafka;

public class TrnLimitExceededException extends RuntimeException {

    public TrnLimitExceededException(SimpleTrn trn) {
        super("Przekroczony limit transakcji: clientId=" + trn.clientId + ", value=" + trn.value
                + " - wymaga ręcznej weryfikacji");
    }
}
