package com.example.orderagent.models;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Objects;

public class OrderEvent {

    @JsonProperty("order_id")
    private String orderId;

    @JsonProperty("issue_type")
    private String issueType;

    @JsonProperty("customer_id")
    private String customerId;

    @JsonProperty("timestamp")
    private String timestamp;

    public OrderEvent() {}

    public OrderEvent(String orderId, String issueType, String customerId, String timestamp) {
        this.orderId = orderId;
        this.issueType = issueType;
        this.customerId = customerId;
        this.timestamp = timestamp;
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public String getIssueType() {
        return issueType;
    }

    public void setIssueType(String issueType) {
        this.issueType = issueType;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public String getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(String timestamp) {
        this.timestamp = timestamp;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        OrderEvent that = (OrderEvent) o;
        return Objects.equals(orderId, that.orderId)
                && Objects.equals(issueType, that.issueType)
                && Objects.equals(customerId, that.customerId)
                && Objects.equals(timestamp, that.timestamp);
    }

    @Override
    public int hashCode() {
        return Objects.hash(orderId, issueType, customerId, timestamp);
    }
}
