package com.example.erpnext_simple_integration.store;

import org.springframework.stereotype.Component;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class ResponseStore {
    private final ConcurrentHashMap<String, String> store = new ConcurrentHashMap<>();

    public void put(String correlationId, String data) {
        store.put(correlationId, data);
    }

    public String remove(String correlationId) {
        return store.remove(correlationId);
    }
}