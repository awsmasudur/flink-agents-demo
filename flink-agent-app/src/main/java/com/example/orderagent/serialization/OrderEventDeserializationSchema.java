package com.example.orderagent.serialization;

import com.example.orderagent.models.OrderEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * Flink DeserializationSchema that converts JSON bytes from Kinesis into OrderEvent POJOs.
 * Malformed records are skipped gracefully with a warning log.
 */
public class OrderEventDeserializationSchema implements DeserializationSchema<OrderEvent> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(OrderEventDeserializationSchema.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Override
    public OrderEvent deserialize(byte[] message) throws IOException {
        try {
            return OBJECT_MAPPER.readValue(message, OrderEvent.class);
        } catch (Exception e) {
            LOG.warn("Failed to deserialize OrderEvent from bytes, skipping record: {}", e.getMessage());
            return null;
        }
    }

    @Override
    public boolean isEndOfStream(OrderEvent nextElement) {
        return false;
    }

    @Override
    public TypeInformation<OrderEvent> getProducedType() {
        return TypeInformation.of(OrderEvent.class);
    }
}
