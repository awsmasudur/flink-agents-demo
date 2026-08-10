package com.example.orderagent;

import com.example.orderagent.models.ResolutionAction;
import com.example.orderagent.models.ShipmentStatus;
import com.example.orderagent.models.NotificationResult;
import com.example.orderagent.models.EscalationResult;
import com.example.orderagent.tools.CheckShipmentStatusTool;
import com.example.orderagent.tools.SendCustomerNotificationTool;
import com.example.orderagent.tools.EscalateToHumanTool;

import org.apache.flink.agents.api.AgentsExecutionEnvironment;
import org.apache.flink.agents.api.agents.ReActAgent;
import org.apache.flink.agents.api.annotation.Tool;
import org.apache.flink.agents.api.annotation.ToolParam;
import org.apache.flink.agents.api.prompt.Prompt;
import org.apache.flink.agents.api.resource.ResourceDescriptor;
import org.apache.flink.agents.api.resource.ResourceName;
import org.apache.flink.agents.api.resource.ResourceType;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.types.Row;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;

/**
 * Flink Agents application for real-time order issue resolution.
 * Consumes late-shipment events from Kafka (MSK), processes via ReActAgent
 * backed by Bedrock Claude, and prints resolution actions.
 */
public class OrderIssueResolutionJob {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String DEFAULT_REGION = "us-east-1";
    private static final String MODEL_ID = "us.anthropic.claude-sonnet-4-5-20250929-v1:0";
    private static final String DEFAULT_BOOTSTRAP_SERVERS =
            "localhost:9092";  // Override via system property: kafka.bootstrap.servers
    private static final String INPUT_TOPIC = "order-events";

    // Tool instances (simulated)
    private static final CheckShipmentStatusTool shipmentTool = new CheckShipmentStatusTool();
    private static final SendCustomerNotificationTool notificationTool = new SendCustomerNotificationTool();
    private static final EscalateToHumanTool escalationTool = new EscalateToHumanTool();

    @Tool(description = "Check the current shipment tracking status for an order by looking it up in the shipments database. Returns carrier name, tracking number, current status (in_transit, delayed, or lost), estimated delivery date, and delay reason if applicable.")
    public static String checkShipmentStatus(@ToolParam(name = "order_id") String orderId) {
        ShipmentStatus status = shipmentTool.execute(orderId);
        return String.format(
                "{\"carrier_name\":\"%s\",\"tracking_number\":\"%s\",\"current_status\":\"%s\",\"estimated_delivery_date\":\"%s\"}",
                status.getCarrierName(), status.getTrackingNumber(),
                status.getCurrentStatus(), status.getEstimatedDeliveryDate());
    }

    @Tool(description = "Send a notification message to a customer about their order status.")
    public static String sendCustomerNotification(
            @ToolParam(name = "customer_id") String customerId,
            @ToolParam(name = "message") String message) {
        NotificationResult result = notificationTool.execute(customerId, message);
        return String.format("{\"notification_id\":\"%s\",\"status\":\"%s\"}",
                result.getNotificationId(), result.getStatus());
    }

    @Tool(description = "Escalate an order issue to a human support agent.")
    public static String escalateToHuman(
            @ToolParam(name = "order_id") String orderId,
            @ToolParam(name = "reason") String reason) {
        EscalationResult result = escalationTool.execute(orderId, reason);
        return String.format("{\"ticket_id\":\"%s\",\"assigned_queue\":\"%s\"}",
                result.getTicketId(), result.getAssignedQueue());
    }

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        AgentsExecutionEnvironment agentsEnv = AgentsExecutionEnvironment.getExecutionEnvironment(env);

        // Read configuration from MSF runtime properties (set via CDK EnvironmentProperties)
        Map<String, Properties> applicationProperties;
        try {
            applicationProperties = com.amazonaws.services.kinesisanalytics.runtime
                    .KinesisAnalyticsRuntime.getApplicationProperties();
        } catch (Exception e) {
            applicationProperties = new java.util.HashMap<>();
        }

        Properties kafkaProps = applicationProperties.getOrDefault("kafka", new Properties());
        Properties agentProps = applicationProperties.getOrDefault("agent", new Properties());

        String region = agentProps.getProperty("aws.region", DEFAULT_REGION);
        String bootstrapServers = kafkaProps.getProperty("bootstrap.servers", DEFAULT_BOOTSTRAP_SERVERS);
        String inputTopic = kafkaProps.getProperty("input.topic", INPUT_TOPIC);

        // Register Bedrock chat model
        agentsEnv.addResource(
                "bedrockConnection",
                ResourceType.CHAT_MODEL_CONNECTION,
                ResourceDescriptor.Builder.newBuilder(ResourceName.ChatModel.BEDROCK_CONNECTION)
                        .addInitialArgument("region", region)
                        .build());

        // Register tools
        agentsEnv
                .addResource("checkShipmentStatus", ResourceType.TOOL,
                        org.apache.flink.agents.api.tools.Tool.fromMethod(
                                OrderIssueResolutionJob.class.getMethod("checkShipmentStatus", String.class)))
                .addResource("sendCustomerNotification", ResourceType.TOOL,
                        org.apache.flink.agents.api.tools.Tool.fromMethod(
                                OrderIssueResolutionJob.class.getMethod("sendCustomerNotification", String.class, String.class)))
                .addResource("escalateToHuman", ResourceType.TOOL,
                        org.apache.flink.agents.api.tools.Tool.fromMethod(
                                OrderIssueResolutionJob.class.getMethod("escalateToHuman", String.class, String.class)));

        // System prompt
        Prompt systemPrompt = Prompt.fromText(loadSystemPrompt());

        // ReAct Agent - null output schema to avoid JSON parse issues
        ReActAgent agent = new ReActAgent(
                ResourceDescriptor.Builder.newBuilder(ResourceName.ChatModel.BEDROCK_SETUP)
                        .addInitialArgument("connection", "bedrockConnection")
                        .addInitialArgument("model", MODEL_ID)
                        .addInitialArgument("temperature", 0.1d)
                        .addInitialArgument("max_tokens", 4096)
                        .addInitialArgument("tools", Arrays.asList(
                                "checkShipmentStatus", "sendCustomerNotification", "escalateToHuman"))
                        .build(),
                systemPrompt,
                null);

        // Kafka Source
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(inputTopic)
                .setGroupId("order-issue-resolution-agent")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<Row> orderEventStream = env
                .fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "kafka-order-events")
                .map(jsonStr -> {
                    Row row = Row.withNames();
                    row.setField("input", jsonStr);
                    return row;
                });

        // Apply agent and write results to DynamoDB
        DataStream<Object> resolutions = agentsEnv
                .fromDataStream(orderEventStream)
                .apply(agent)
                .toDataStream();

        String dynamoTableName = System.getProperty("dynamodb.table.name", "order-resolutions");
        resolutions.map(new com.example.orderagent.sink.DynamoDbResolutionSink(dynamoTableName, region)).print();

        agentsEnv.execute("order-issue-resolution-agent");
    }

    private static String loadSystemPrompt() {
        try (InputStream is = OrderIssueResolutionJob.class.getClassLoader()
                .getResourceAsStream("system-prompt.txt")) {
            if (is == null) {
                throw new RuntimeException("system-prompt.txt not found in classpath");
            }
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
                return reader.lines().collect(Collectors.joining("\n"));
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to load system prompt", e);
        }
    }
}
