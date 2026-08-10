package com.example.orderagent.models;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Response model for the CheckShipmentStatusTool.
 * Contains shipment tracking details for an order.
 */
public class ShipmentStatus {

    @JsonProperty("carrier_name")
    private String carrierName;

    @JsonProperty("tracking_number")
    private String trackingNumber;

    @JsonProperty("current_status")
    private String currentStatus;

    @JsonProperty("estimated_delivery_date")
    private String estimatedDeliveryDate;

    public ShipmentStatus() {}

    public ShipmentStatus(String carrierName, String trackingNumber, String currentStatus, String estimatedDeliveryDate) {
        this.carrierName = carrierName;
        this.trackingNumber = trackingNumber;
        this.currentStatus = currentStatus;
        this.estimatedDeliveryDate = estimatedDeliveryDate;
    }

    public String getCarrierName() {
        return carrierName;
    }

    public String getTrackingNumber() {
        return trackingNumber;
    }

    public String getCurrentStatus() {
        return currentStatus;
    }

    public String getEstimatedDeliveryDate() {
        return estimatedDeliveryDate;
    }
}
