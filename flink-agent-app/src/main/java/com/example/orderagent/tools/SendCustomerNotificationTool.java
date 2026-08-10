package com.example.orderagent.tools;

import com.example.orderagent.models.NotificationResult;

/**
 * Simulated tool that sends a notification to a customer.
 * Returns a deterministic NotificationResult with a notification_id based on the customerId
 * and status "sent".
 */
public class SendCustomerNotificationTool {

    /**
     * Sends a simulated customer notification.
     *
     * @param customerId the customer identifier
     * @param message    the notification message content
     * @return a NotificationResult with a deterministic notification_id and status "sent"
     */
    public NotificationResult execute(String customerId, String message) {
        String notificationId = "NOTIF-" + customerId.hashCode();
        return new NotificationResult(notificationId, "sent");
    }
}
