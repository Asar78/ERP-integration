package com.example.erpnext_simple_integration.controller;

import com.example.erpnext_simple_integration.store.ResponseStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping("/orders")
public class OrderController {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ResponseStore responseStore;

    private static final String CREATE_TOPIC = "erpnext.order.create";
    private static final String GET_TOPIC    = "erpnext.order.get";

    @PostMapping
    public String createOrder(@RequestBody String orderJson) {
        kafkaTemplate.send(CREATE_TOPIC, orderJson);
        return "Order sent to Kafka. Check ERPNext.";
    }

    @GetMapping("/{orderName}")
    public String getOrder(@PathVariable String orderName) throws InterruptedException {
        String correlationId = UUID.randomUUID().toString();

        kafkaTemplate.send(MessageBuilder
                .withPayload(orderName)
                .setHeader(KafkaHeaders.TOPIC, GET_TOPIC)
                .setHeader("correlationId", correlationId)
                .build());

        String reply = null;
        for (int i = 0; i < 50; i++) {
            reply = responseStore.remove(correlationId);
            if (reply != null) break;
            Thread.sleep(200);
        }

        return reply != null ? reply : "{\"error\": \"Timeout waiting for ERPNext response\"}";
    }
}