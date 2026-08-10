package com.example.orderagent.serialization;

import com.example.orderagent.models.ResolutionAction;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.SerializationSchema;

/**
 * Serialization schema for ResolutionAction objects.
 * Serializes ResolutionAction POJOs to JSON bytes for publishing to Kinesis.
 * Provides partition key extraction using order_id to ensure all events
 * for the same order land on the same shard.
 */
public class ResolutionActionSerializationSchema implements SerializationSchema<ResolutionAction> {

    private static final long serialVersionUID = 1L;

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Override
    public byte[] serialize(ResolutionAction action) {
        try {
            return OBJECT_MAPPER.writeValueAsBytes(action);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize ResolutionAction to JSON", e);
        }
    }

    /**
     * Extracts the partition key from a ResolutionAction.
     * Uses order_id as the partition key to ensure all records for the same order
     * are written to the same Kinesis shard.
     *
     * @param action the ResolutionAction to extract the partition key from
     * @return the order_id as the partition key
     */
    public static String getPartitionKey(ResolutionAction action) {
        return action.getOrderId();
    }
}
