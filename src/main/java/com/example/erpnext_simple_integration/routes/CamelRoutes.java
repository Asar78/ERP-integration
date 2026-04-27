package com.example.erpnext_simple_integration.routes;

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

    @Value("${erpnext.api.key}")
    private String apiKey;

    @Value("${erpnext.api.secret}")
    private String apiSecret;

    @Value("${erpnext.base.url}")
    private String baseUrl;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public void configure() {
        onException(Exception.class)
            .log("Error: ${exception.message}")
            .handled(true);

        // ---- Create Sales Order ----
        from("kafka:erpnext.order.create?brokers=localhost:9092")
            .log("Received create request: ${body}")
            .process(this::transformCreatePayload)
            .setHeader("Authorization", constant("token " + apiKey + ":" + apiSecret))
            .setHeader("Content-Type", constant("application/json"))
            .setHeader(Exchange.HTTP_METHOD, constant("POST"))
            .toD(baseUrl + "/api/resource/Sales%20Order")
            .log("Sales Order created, response: ${body}");

        // ---- Fetch Sales Order ----
        from("kafka:erpnext.order.get?brokers=localhost:9092")
            .log("Received fetch request for: ${body}")
            .setHeader("Authorization", constant("token " + apiKey + ":" + apiSecret))
            .setHeader(Exchange.HTTP_METHOD, constant("GET"))
            .toD(baseUrl + "/api/resource/Sales%20Order/${body}")
            .log("Fetched order: ${body}")
            .to("kafka:erpnext.order.reply?brokers=localhost:9092");
    }

    private void transformCreatePayload(Exchange exchange) throws Exception {
        String json = exchange.getIn().getBody(String.class);
        JsonNode root = objectMapper.readTree(json);

        String customer = root.path("customer").asText("Default Customer");
        String deliveryDate = root.path("delivery_date").asText("2026-12-31");
        // ⭐ Extract company from incoming JSON, or use a default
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
        payload.put("company", company);   // <-- required field

        String result = objectMapper.writeValueAsString(payload);
        exchange.getIn().setBody(result);
    }
}