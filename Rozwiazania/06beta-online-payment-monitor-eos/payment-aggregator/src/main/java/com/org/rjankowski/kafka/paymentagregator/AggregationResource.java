package com.org.rjankowski.kafka.paymentagregator;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.TreeMap;

/** Podgląd zatwierdzonych agregatów: GET /aggregations, GET /aggregations/{clientId} */
@RestController
public class AggregationResource {

    @GetMapping("/aggregations")
    public Map<String, Aggregation> all() {
        return new TreeMap<>(DbInMemory.aggregations);
    }

    @GetMapping("/aggregations/{clientId}")
    public ResponseEntity<Aggregation> one(@PathVariable String clientId) {
        Aggregation aggregation = DbInMemory.aggregations.get(clientId);
        return aggregation == null ? ResponseEntity.notFound().build() : ResponseEntity.ok(aggregation);
    }
}
