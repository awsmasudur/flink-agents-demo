package com.example.orderagent.tools;

import com.example.orderagent.models.EscalationResult;

/**
 * Simulated tool that escalates an order issue to a human agent.
 * Returns deterministic values for PoC validation and easy testing.
 */
public class EscalateToHumanTool {

    /**
     * Escalates an order issue to a human agent queue.
     *
     * @param orderId the order ID to escalate (e.g. "ORD-003")
     * @param reason  the reason for escalation (e.g. "shipment lost")
     * @return an EscalationResult with a deterministic ticket_id and assigned_queue
     */
    public EscalationResult execute(String orderId, String reason) {
        String ticketId = "TICKET-" + orderId;
        String assignedQueue = "shipment-issues";
        return new EscalationResult(ticketId, assignedQueue);
    }
}
