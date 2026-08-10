# Flink Agents PoC — Real-Time Order Issue Resolution with Bedrock

A proof-of-concept demonstrating [Apache Flink Agents](https://nightlies.apache.org/flink/flink-agents-docs-release-0.3/) running on **Amazon Managed Service for Apache Flink** with **Amazon Bedrock** (Claude) as the LLM backend.

The agent consumes late-shipment order events from Amazon MSK (Kafka), autonomously reasons about them using a ReAct loop, calls tools (check shipment status, notify customers, escalate), and writes structured resolutions to DynamoDB.

## Architecture

```
Lambda Producer → Amazon MSK (Kafka) → Managed Flink (Flink Agents + ReActAgent)
                                              │
                                              ├── calls Bedrock (Claude Haiku 4.5)
                                              ├── executes tools locally
                                              └── writes results → DynamoDB
```

## What the Agent Does

For each order event, the agent:
1. Calls `check_shipment_status` tool to get tracking info
2. Based on status:
   - **delayed/in_transit** → calls `send_customer_notification`, marks resolved
   - **lost** → calls `escalate_to_human`, marks escalated
3. Produces a JSON resolution written to DynamoDB

All tool decisions are made by the LLM — no hardcoded if/else logic.

## Project Structure

```
flink-agent-app/          # Java Flink Agents application (Maven)
  src/main/java/          # Main job, tools, models, DynamoDB sink
  src/main/resources/     # system-prompt.txt
  pom.xml                 # Flink 2.3 + Agents 0.3-SNAPSHOT + Kafka connector

infra/                    # CDK (TypeScript) infrastructure
  lib/flink-agent-stack.ts
  bin/app.ts

lambda_producer/          # Python Lambda that produces events to Kafka
  handler.py
  events.py
```

## Prerequisites

- AWS account with Bedrock model access (Claude Haiku 4.5)
- Amazon MSK cluster
- Java 11+, Maven 3.8+
- Node.js 18+, AWS CDK CLI
- Python 3.12 (for Lambda)

## Setup

### 1. Build Flink Agents from Source

Flink Agents 0.3-SNAPSHOT isn't on Maven Central yet. Clone and build:

```bash
git clone https://github.com/apache/flink-agents.git
cd flink-agents
mvn install -DskipTests -pl api,runtime,plan,ide-support,integrations/chat-models/bedrock
```

### 2. Configure Environment

Set environment variables for CDK deployment:

```bash
export MSK_BOOTSTRAP_SERVERS="broker1:9092,broker2:9092,broker3:9092"
export MSK_SUBNET_IDS="subnet-aaa,subnet-bbb,subnet-ccc"
export MSK_SECURITY_GROUP_ID="sg-xxxxxxxx"
export VPC_ID="vpc-xxxxxxxx"
```

### 3. Build the Flink App

```bash
cd flink-agent-app
mvn clean package -DskipTests
mkdir -p target/deploy
cp target/flink-agent-app-1.0-SNAPSHOT.jar target/deploy/flink-agent-app.jar
```

### 4. Install Lambda Dependencies

```bash
pip install kafka-python-ng -t lambda_producer/package
```

### 5. Deploy Infrastructure

```bash
cd infra
npm install
npx cdk deploy --require-approval never
```

### 6. Start the Flink App

After CDK deploys, the app is in READY state. Start it:

```bash
aws kinesisanalyticsv2 start-application \
  --application-name <app-name-from-cdk-output> \
  --run-configuration '{"ApplicationRestoreConfiguration":{"ApplicationRestoreType":"SKIP_RESTORE_FROM_SNAPSHOT"}}'
```

### 7. Produce Events

```bash
aws lambda invoke --function-name <producer-fn-from-cdk-output> --payload '{}' response.json
```

### 8. Check Results

```bash
aws dynamodb scan --table-name order-resolutions
```

Expected output:
```json
{
  "order_id": "ORD-001",
  "resolution_status": "resolved",
  "actions_taken": ["check_shipment_status", "send_customer_notification"],
  "resolution_summary": "Order is delayed. Customer notified with updated ETA."
}
```




## License

This PoC is for educational purposes. Apache Flink Agents is licensed under Apache 2.0.
