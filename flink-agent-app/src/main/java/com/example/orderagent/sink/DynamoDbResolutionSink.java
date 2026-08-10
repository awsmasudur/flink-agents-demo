package com.example.orderagent.sink;

import com.amazonaws.services.dynamodbv2.AmazonDynamoDB;
import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClientBuilder;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.PutItemRequest;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Writes agent output (String) to DynamoDB. Extracts JSON if embedded in text.
 */
public class DynamoDbResolutionSink extends RichMapFunction<Object, Object> {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final String tableName;
    private final String region;
    private transient AmazonDynamoDB dynamoDb;

    public DynamoDbResolutionSink(String tableName, String region) {
        this.tableName = tableName;
        this.region = region;
    }

    @Override
    public void open(OpenContext openContext) {
        dynamoDb = AmazonDynamoDBClientBuilder.standard()
                .withRegion(region)
                .build();
    }

    @Override
    public Object map(Object value) throws Exception {
        String raw = value != null ? value.toString() : "";

        // Try to extract JSON from the response (model may add preamble text)
        String json = extractJson(raw);

        Map<String, AttributeValue> item = new HashMap<>();
        item.put("processed_at", new AttributeValue().withS(Instant.now().toString()));
        item.put("raw_output", new AttributeValue().withS(raw));

        if (json != null) {
            try {
                Map<String, Object> parsed = MAPPER.readValue(json, Map.class);
                item.put("order_id", new AttributeValue().withS(getStr(parsed, "order_id", "unknown-" + System.currentTimeMillis())));
                item.put("issue_type", new AttributeValue().withS(getStr(parsed, "issue_type", "unknown")));
                item.put("resolution_status", new AttributeValue().withS(getStr(parsed, "resolution_status", "unknown")));
                item.put("resolution_summary", new AttributeValue().withS(getStr(parsed, "resolution_summary", "")));

                Object actionsTaken = parsed.get("actions_taken");
                if (actionsTaken instanceof List && !((List<?>) actionsTaken).isEmpty()) {
                    item.put("actions_taken", new AttributeValue().withSS((List<String>) actionsTaken));
                }

                String reasoning = getStr(parsed, "reasoning", "");
                if (!reasoning.isEmpty()) {
                    item.put("reasoning", new AttributeValue().withS(reasoning));
                }
            } catch (Exception e) {
                item.put("order_id", new AttributeValue().withS("parse-error-" + System.currentTimeMillis()));
                item.put("parse_error", new AttributeValue().withS(e.getMessage()));
            }
        } else {
            item.put("order_id", new AttributeValue().withS("no-json-" + System.currentTimeMillis()));
        }

        dynamoDb.putItem(new PutItemRequest()
                .withTableName(tableName)
                .withItem(item));

        return value;
    }

    @Override
    public void close() {
        if (dynamoDb != null) {
            dynamoDb.shutdown();
        }
    }

    /**
     * Extract the first JSON object from a string that may contain preamble text.
     */
    private static String extractJson(String text) {
        if (text == null || text.isEmpty()) return null;
        int start = text.indexOf('{');
        if (start == -1) return null;
        int braces = 0;
        for (int i = start; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '{') braces++;
            else if (c == '}') braces--;
            if (braces == 0) {
                return text.substring(start, i + 1);
            }
        }
        return null;
    }

    private static String getStr(Map<String, Object> map, String key, String defaultValue) {
        Object val = map.get(key);
        return val != null ? val.toString() : defaultValue;
    }
}
