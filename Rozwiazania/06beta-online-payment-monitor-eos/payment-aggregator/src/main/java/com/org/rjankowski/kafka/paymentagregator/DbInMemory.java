package com.org.rjankowski.kafka.paymentagregator;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Zatwierdzony stan agregatów (tylko to, co weszło w zacommitowaną transakcję).
 * ConcurrentHashMap, bo czyta go też wątek HTTP (AggregationResource).
 * Po restarcie stan jest odtwarzany z topiku payment-aggregation (StateRestorer).
 */
public class DbInMemory {
    static final Map<String, Aggregation> aggregations = new ConcurrentHashMap<>();
}
