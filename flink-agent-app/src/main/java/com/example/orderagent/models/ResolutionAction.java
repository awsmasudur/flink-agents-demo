package com.example.orderagent.models;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import java.util.Objects;

public class ResolutionAction {

    @JsonProperty("order_id")
    private String orderId;

    @JsonProperty("issue_type")
    private String issueType;

    @JsonProperty("actions_taken")
    private List<String> actionsTaken;

    @JsonProperty("resolution_summary")
    private String resolutionSummary;

    @JsonProperty("resolution_status")
    private String resolutionStatus; // "resolved" or "escalated"

    public ResolutionAction() {}

    public ResolutionAction(String orderId, String issueType, List<String> actionsTaken,
                            String resolutionSummary, String resolutionStatus) {
        this.orderId = orderId;
        this.issueType = issueType;
        this.actionsTaken = actionsTaken;
        this.resolutionSummary = resolutionSummary;
        this.resolutionStatus = resolutionStatus;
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

    public List<String> getActionsTaken() {
        return actionsTaken;
    }

    public void setActionsTaken(List<String> actionsTaken) {
        this.actionsTaken = actionsTaken;
    }

    public String getResolutionSummary() {
        return resolutionSummary;
    }

    public void setResolutionSummary(String resolutionSummary) {
        this.resolutionSummary = resolutionSummary;
    }

    public String getResolutionStatus() {
        return resolutionStatus;
    }

    public void setResolutionStatus(String resolutionStatus) {
        this.resolutionStatus = resolutionStatus;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ResolutionAction that = (ResolutionAction) o;
        return Objects.equals(orderId, that.orderId)
                && Objects.equals(issueType, that.issueType)
                && Objects.equals(actionsTaken, that.actionsTaken)
                && Objects.equals(resolutionSummary, that.resolutionSummary)
                && Objects.equals(resolutionStatus, that.resolutionStatus);
    }

    @Override
    public int hashCode() {
        return Objects.hash(orderId, issueType, actionsTaken, resolutionSummary, resolutionStatus);
    }
}
