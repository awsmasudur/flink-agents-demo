package com.example.orderagent.models;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Response model for the EscalateToHumanTool.
 * Contains the result of escalating an issue to a human agent.
 */
public class EscalationResult {

    @JsonProperty("ticket_id")
    private String ticketId;

    @JsonProperty("assigned_queue")
    private String assignedQueue;

    public EscalationResult() {}

    public EscalationResult(String ticketId, String assignedQueue) {
        this.ticketId = ticketId;
        this.assignedQueue = assignedQueue;
    }

    public String getTicketId() {
        return ticketId;
    }

    public String getAssignedQueue() {
        return assignedQueue;
    }
}
