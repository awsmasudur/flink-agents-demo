package com.example.orderagent.models;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Response model for the SendCustomerNotificationTool.
 * Contains the result of sending a customer notification.
 */
public class NotificationResult {

    @JsonProperty("notification_id")
    private String notificationId;

    @JsonProperty("status")
    private String status;

    public NotificationResult() {}

    public NotificationResult(String notificationId, String status) {
        this.notificationId = notificationId;
        this.status = status;
    }

    public String getNotificationId() {
        return notificationId;
    }

    public String getStatus() {
        return status;
    }
}
