package com.example.orderagent.tools;

import com.amazonaws.services.dynamodbv2.AmazonDynamoDB;
import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClientBuilder;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.GetItemRequest;
import com.amazonaws.services.dynamodbv2.model.GetItemResult;
import com.example.orderagent.models.ShipmentStatus;

import java.util.HashMap;
import java.util.Map;

/**
 * Tool that checks shipment status from the order-shipments DynamoDB table.
 * The table is pre-populated with seed data during CDK deployment.
 */
public class CheckShipmentStatusTool {

    private static final String TABLE_NAME = "order-shipments";
    private static final String REGION = "us-east-1";
    private final AmazonDynamoDB dynamoDb;

    public CheckShipmentStatusTool() {
        this.dynamoDb = AmazonDynamoDBClientBuilder.standard()
                .withRegion(REGION)
                .build();
    }

    public ShipmentStatus execute(String orderId) {
        Map<String, AttributeValue> key = new HashMap<>();
        key.put("order_id", new AttributeValue().withS(orderId));

        GetItemResult result = dynamoDb.getItem(new GetItemRequest()
                .withTableName(TABLE_NAME)
                .withKey(key));

        Map<String, AttributeValue> item = result.getItem();
        if (item == null) {
            // Order not found in shipments table
            return new ShipmentStatus("Unknown", "N/A", "unknown",
                    "No tracking data available for this order");
        }

        String carrierName = getStr(item, "carrier_name", "Unknown");
        String trackingNumber = getStr(item, "tracking_number", "N/A");
        String currentStatus = getStr(item, "current_status", "unknown");
        String estimatedDeliveryDate = getStr(item, "estimated_delivery_date", null);
        String delayReason = getStr(item, "delay_reason", "");

        // Include delay reason in the estimated_delivery_date field for the agent to see
        String deliveryInfo = estimatedDeliveryDate != null
                ? estimatedDeliveryDate + " (Reason: " + delayReason + ")"
                : "Unknown - " + delayReason;

        return new ShipmentStatus(carrierName, trackingNumber, currentStatus, deliveryInfo);
    }

    private static String getStr(Map<String, AttributeValue> item, String key, String defaultVal) {
        AttributeValue val = item.get(key);
        return val != null && val.getS() != null ? val.getS() : defaultVal;
    }
}
