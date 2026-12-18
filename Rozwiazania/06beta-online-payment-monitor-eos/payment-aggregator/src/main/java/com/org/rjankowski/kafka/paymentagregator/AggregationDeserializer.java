package com.org.rjankowski.kafka.paymentagregator;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;

import java.io.IOException;

public class AggregationDeserializer implements Deserializer<Aggregation> {

    private final ObjectMapper objectMapper = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    @Override
    public Aggregation deserialize(String topic, byte[] data) {
        if (data == null) {
            return null; // tombstone
        }
        try {
            return objectMapper.readValue(data, Aggregation.class);
        } catch (IOException e) {
            throw new SerializationException("Nie udało się zdeserializować agregatu", e);
        }
    }
}
