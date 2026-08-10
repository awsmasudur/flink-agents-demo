"""CDK Custom Resource Lambda that seeds the order-shipments DynamoDB table."""

import json
import boto3
import urllib.request

SEED_DATA = [
    {
        "order_id": "ORD-001",
        "carrier_name": "FastShip Logistics",
        "tracking_number": "TRK-FS-78234",
        "current_status": "delayed",
        "estimated_delivery_date": "2024-01-18",
        "last_update": "2024-01-15T08:00:00Z",
        "delay_reason": "Weather disruption at sorting facility",
    },
    {
        "order_id": "ORD-002",
        "carrier_name": "QuickDeliver",
        "tracking_number": "TRK-QD-44521",
        "current_status": "in_transit",
        "estimated_delivery_date": "2024-01-16",
        "last_update": "2024-01-15T09:30:00Z",
        "delay_reason": "Minor routing delay",
    },
    {
        "order_id": "ORD-003",
        "carrier_name": "GlobalPost",
        "tracking_number": "TRK-GP-99012",
        "current_status": "lost",
        "last_update": "2024-01-10T14:00:00Z",
        "delay_reason": "Package not scanned since Jan 10. Investigation in progress..",
    },
    {
        "order_id": "ORD-004",
        "carrier_name": "FastShip Logistics",
        "tracking_number": "TRK-FS-81099",
        "current_status": "delayed",
        "estimated_delivery_date": "2024-01-20",
        "last_update": "2024-01-14T16:00:00Z",
        "delay_reason": "High volume backlog at regional hub",
    },
    {
        "order_id": "ORD-005",
        "carrier_name": "QuickDeliver",
        "tracking_number": "TRK-QD-55678",
        "current_status": "in_transit",
        "estimated_delivery_date": "2024-01-17",
        "last_update": "2024-01-15T07:45:00Z",
        "delay_reason": "Out for delivery, delayed by driver shortage",
    },
]


def send_response(event, context, status, data=None):
    """Send response to CloudFormation."""
    body = json.dumps({
        "Status": status,
        "Reason": f"See CloudWatch Log Stream: {context.log_stream_name}",
        "PhysicalResourceId": context.log_stream_name,
        "StackId": event["StackId"],
        "RequestId": event["RequestId"],
        "LogicalResourceId": event["LogicalResourceId"],
        "Data": data or {},
    })
    req = urllib.request.Request(
        event["ResponseURL"],
        data=body.encode("utf-8"),
        headers={"Content-Type": ""},
        method="PUT",
    )
    urllib.request.urlopen(req)


def handler(event, context):
    """Handles CloudFormation custom resource lifecycle events."""
    try:
        request_type = event.get("RequestType", "Create")

        if request_type == "Delete":
            send_response(event, context, "SUCCESS")
            return

        table_name = event["ResourceProperties"]["TableName"]
        dynamodb = boto3.resource("dynamodb")
        table = dynamodb.Table(table_name)

        with table.batch_writer() as batch:
            for item in SEED_DATA:
                batch.put_item(Item=item)

        send_response(event, context, "SUCCESS", {
            "Message": f"Seeded {len(SEED_DATA)} items into {table_name}"
        })
    except Exception as e:
        print(f"Error: {e}")
        send_response(event, context, "FAILED", {"Message": str(e)})
