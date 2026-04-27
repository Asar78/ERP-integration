package com.example.erpnext_simple_integration.consumer;

import com.example.erpnext_simple_integration.store.ResponseStore;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class ReplyConsumer {

    @Autowired
    private ResponseStore responseStore;

    @KafkaListener(topics = "erpnext.order.reply", groupId = "simple-app")
    public void onReply(ConsumerRecord<String, String> record) {
        String correlationId = new String(record.headers().lastHeader("correlationId").value());
        responseStore.put(correlationId, record.value());
    }
}