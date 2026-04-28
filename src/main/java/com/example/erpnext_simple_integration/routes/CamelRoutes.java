package com.example.erpnext_simple_integration.routes;

import com.example.erpnext_simple_integration.entity.SalesOrderRecord;
import com.example.erpnext_simple_integration.repository.SalesOrderRecordRepository;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

@Component
public class CamelRoutes extends RouteBuilder {

    @Value("${erpnext.api-key}")
    private String apiKey;

    @Value("${erpnext.api-secret}")
    private String apiSecret;

    @Value("${erpnext.base-url}")
    private String baseUrl;

    private final SalesOrderRecordRepository orderRepository;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public CamelRoutes(SalesOrderRecordRepository orderRepository) {
        this.orderRepository = orderRepository;
    }

    @Override
    public void configure() {
        onException(Exception.class)
            .log("Error: ${exception.message}")
            .handled(true);

        // ---- Create Sales Order ----
        from("kafka:{{kafka-topics.create}}?brokers={{camel.component.kafka.brokers}}")
            .log("Received create request: ${body}")
            .process(this::transformCreatePayload)
            .setHeader("Authorization", constant("token " + apiKey + ":" + apiSecret))
            .setHeader("Content-Type", constant("application/json"))
            .setHeader(Exchange.HTTP_METHOD, constant("POST"))
            .toD(baseUrl + "/api/resource/Sales%20Order")
            .log("Sales Order created: ${body}")
            .process(this::saveToDatabase);

        // ---- Fetch Sales Order ----
        from("kafka:{{kafka-topics.get}}?brokers={{camel.component.kafka.brokers}}")
            .log("Received fetch request for: ${body}")
            .setHeader("Authorization", constant("token " + apiKey + ":" + apiSecret))
            .setHeader(Exchange.HTTP_METHOD, constant("GET"))
            .toD(baseUrl + "/api/resource/Sales%20Order/${body}")
            .log("Fetched order: ${body}")
            .process(this::saveFetchedToDatabase)   // <-- saves fetched data
            .to("kafka:{{kafka-topics.reply}}?brokers={{camel.component.kafka.brokers}}");
    }

    private void transformCreatePayload(Exchange exchange) throws Exception {
        String json = exchange.getIn().getBody(String.class);
        JsonNode root = objectMapper.readTree(json);

        String customer = root.path("customer").asText("Default Customer");
        String deliveryDate = root.path("delivery_date").asText("2026-12-31");
        String company = root.path("company").asText("Archimedis");

        List<Map<String, Object>> items = new ArrayList<>();
        JsonNode itemsNode = root.path("items");
        if (itemsNode.isArray()) {
            items = StreamSupport.stream(itemsNode.spliterator(), false)
                .map(item -> {
                    Map<String, Object> itemMap = new LinkedHashMap<>();
                    itemMap.put("item_code", item.path("item_code").asText("TEST001"));
                    itemMap.put("qty", item.path("qty").asInt(1));
                    return itemMap;
                })
                .collect(Collectors.toList());
        }

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("customer", customer);
        payload.put("items", items);
        payload.put("delivery_date", deliveryDate);
        payload.put("company", company);

        String result = objectMapper.writeValueAsString(payload);
        exchange.getIn().setBody(result);
    }

    private void saveToDatabase(Exchange exchange) throws Exception {
        String response = exchange.getIn().getBody(String.class);
        JsonNode root = objectMapper.readTree(response);
        JsonNode data = root.path("data");
        if (!data.isMissingNode()) {
            String orderName = data.path("name").asText();
            String customer = data.path("customer").asText();
            String deliveryDate = data.path("delivery_date").asText();
            double totalQty = data.path("total_qty").asDouble(0);
            String company = data.path("company").asText("Archimedis");

            SalesOrderRecord record = new SalesOrderRecord(orderName, customer, deliveryDate, totalQty, company);
            orderRepository.save(record);
            log.info("✅ Saved Sales Order {} to database", orderName);
        }
    }

    // ---------- NEW: Save fetched order ----------
    private void saveFetchedToDatabase(Exchange exchange) throws Exception {
        String response = exchange.getIn().getBody(String.class);
        JsonNode root = objectMapper.readTree(response);
        JsonNode data = root.path("data");
        if (!data.isMissingNode()) {
            String orderName = data.path("name").asText();
            String customer = data.path("customer").asText();
            String deliveryDate = data.path("delivery_date").asText();
            double totalQty = data.path("total_qty").asDouble(0);
            String company = data.path("company").asText("Archimedis");

            Optional<SalesOrderRecord> existing = orderRepository.findByOrderName(orderName);
            if (existing.isPresent()) {
                SalesOrderRecord rec = existing.get();
                rec.setCustomer(customer);
                rec.setDeliveryDate(deliveryDate);
                rec.setTotalQty(totalQty);
                rec.setCompany(company);
                orderRepository.save(rec);
                log.info("🔄 Updated Sales Order {} in database", orderName);
            } else {
                SalesOrderRecord rec = new SalesOrderRecord(orderName, customer, deliveryDate, totalQty, company);
                orderRepository.save(rec);
                log.info("✅ Saved fetched Sales Order {} to database", orderName);
            }
        }
    }
}