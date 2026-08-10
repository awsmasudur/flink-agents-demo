import * as cdk from 'aws-cdk-lib';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as s3deploy from 'aws-cdk-lib/aws-s3-deployment';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as dynamodb from 'aws-cdk-lib/aws-dynamodb';
import * as cr from 'aws-cdk-lib/custom-resources';
import * as kinesisanalyticsv2 from 'aws-cdk-lib/aws-kinesisanalyticsv2';
import { Construct } from 'constructs';
import * as path from 'path';

export class FlinkAgentStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    // MSK cluster config — REPLACE with your own values
    const mskBootstrapServers = process.env.MSK_BOOTSTRAP_SERVERS || '<your-msk-bootstrap-servers>';
    const mskSubnetIds = (process.env.MSK_SUBNET_IDS || 'subnet-xxx,subnet-yyy,subnet-zzz').split(',');
    const mskSecurityGroupId = process.env.MSK_SECURITY_GROUP_ID || 'sg-xxxxxxxx';
    const vpcId = process.env.VPC_ID || 'vpc-xxxxxxxx';

    // Import existing VPC and subnets
    const vpc = ec2.Vpc.fromLookup(this, 'MskVpc', { vpcId });
    const securityGroup = ec2.SecurityGroup.fromSecurityGroupId(this, 'MskSg', mskSecurityGroupId);

    // --- DynamoDB table for resolution results ---
    const resolutionsTable = new dynamodb.Table(this, 'OrderResolutions', {
      tableName: 'order-resolutions',
      partitionKey: { name: 'order_id', type: dynamodb.AttributeType.STRING },
      sortKey: { name: 'processed_at', type: dynamodb.AttributeType.STRING },
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    // --- DynamoDB table for shipment data (queried by the agent's tool) ---
    const shipmentsTable = new dynamodb.Table(this, 'OrderShipments', {
      tableName: 'order-shipments',
      partitionKey: { name: 'order_id', type: dynamodb.AttributeType.STRING },
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    // --- Seed shipment data via Custom Resource Lambda ---
    const seedDataFn = new lambda.Function(this, 'SeedShipmentData', {
      runtime: lambda.Runtime.PYTHON_3_12,
      handler: 'handler.handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '../../lambda_seed_data')),
      memorySize: 128,
      timeout: cdk.Duration.seconds(30),
    });
    shipmentsTable.grantWriteData(seedDataFn);

    new cdk.CustomResource(this, 'SeedShipmentDataCR', {
      serviceToken: seedDataFn.functionArn,
      properties: {
        TableName: shipmentsTable.tableName,
        // Change this value to force re-seeding on updates
        Version: '1',
      },
    });

    // --- S3 bucket for Flink fat JAR ---
    const artifactBucket = new s3.Bucket(this, 'FlinkArtifacts', {
      removalPolicy: cdk.RemovalPolicy.DESTROY,
      autoDeleteObjects: true,
    });

    // --- Upload Flink fat JAR to S3 ---
    const jarDeployment = new s3deploy.BucketDeployment(this, 'DeployFlinkJar', {
      sources: [s3deploy.Source.asset(path.join(__dirname, '../../flink-agent-app/target/deploy'))],
      destinationBucket: artifactBucket,
      memoryLimit: 1024,
      ephemeralStorageSize: cdk.Size.mebibytes(1024),
    });

    // --- Lambda Producer (writes to Kafka, runs in MSK VPC) ---
    const producerFn = new lambda.Function(this, 'OrderEventProducer', {
      runtime: lambda.Runtime.PYTHON_3_12,
      handler: 'handler.handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '../../lambda_producer')),
      memorySize: 256,
      timeout: cdk.Duration.seconds(60),
      vpc,
      vpcSubnets: { subnets: mskSubnetIds.map((id, i) => ec2.Subnet.fromSubnetId(this, `LambdaSubnet${i}`, id)) },
      securityGroups: [securityGroup],
      allowPublicSubnet: true,
      environment: {
        BOOTSTRAP_SERVERS: mskBootstrapServers,
        TOPIC_NAME: 'order-events',
      },
    });

    // --- Flink Application IAM Role ---
    const flinkRole = new iam.Role(this, 'FlinkAppRole', {
      assumedBy: new iam.ServicePrincipal('kinesisanalytics.amazonaws.com'),
    });

    artifactBucket.grantRead(flinkRole);

    // Bedrock invoke permission
    flinkRole.addToPolicy(new iam.PolicyStatement({
      actions: ['bedrock:InvokeModel', 'bedrock:InvokeModelWithResponseStream'],
      resources: ['arn:aws:bedrock:*::foundation-model/anthropic.claude-haiku-4-5-20251001-v1:0'],
    }));

    // CloudWatch Logs
    flinkRole.addToPolicy(new iam.PolicyStatement({
      actions: ['logs:PutLogEvents', 'logs:CreateLogGroup', 'logs:CreateLogStream', 'logs:DescribeLogGroups', 'logs:DescribeLogStreams'],
      resources: ['*'],
    }));

    // VPC networking for MSK access
    flinkRole.addToPolicy(new iam.PolicyStatement({
      actions: [
        'ec2:DescribeVpcs',
        'ec2:DescribeSubnets',
        'ec2:DescribeSecurityGroups',
        'ec2:DescribeDhcpOptions',
        'ec2:CreateNetworkInterface',
        'ec2:CreateNetworkInterfacePermission',
        'ec2:DescribeNetworkInterfaces',
        'ec2:DeleteNetworkInterface',
      ],
      resources: ['*'],
    }));

    // DynamoDB write access for results, read access for shipment lookups
    resolutionsTable.grantWriteData(flinkRole);
    shipmentsTable.grantReadData(flinkRole);

    // --- Managed Flink Application ---
    const flinkApp = new kinesisanalyticsv2.CfnApplication(this, 'FlinkAgentApp', {
      runtimeEnvironment: 'FLINK-2_3',
      serviceExecutionRole: flinkRole.roleArn,
      applicationConfiguration: {
        applicationCodeConfiguration: {
          codeContent: {
            s3ContentLocation: {
              bucketArn: artifactBucket.bucketArn,
              fileKey: 'flink-agent-app.jar',
            },
          },
          codeContentType: 'ZIPFILE',
        },
        environmentProperties: {
          propertyGroups: [
            {
              propertyGroupId: 'kafka',
              propertyMap: {
                'bootstrap.servers': mskBootstrapServers,
                'input.topic': 'order-events',
              },
            },
            {
              propertyGroupId: 'agent',
              propertyMap: {
                'aws.region': 'us-east-1',
                'model.id': 'us.anthropic.claude-haiku-4-5-20251001-v1:0',
                'dynamodb.table.name': 'order-resolutions',
                'shipments.table.name': 'order-shipments',
              },
            },
          ],
        },
        flinkApplicationConfiguration: {
          parallelismConfiguration: {
            configurationType: 'CUSTOM',
            parallelism: 1,
            parallelismPerKpu: 1,
          },
          checkpointConfiguration: {
            configurationType: 'CUSTOM',
            checkpointingEnabled: true,
            checkpointInterval: 60000,
            minPauseBetweenCheckpoints: 5000,
          },
        },
        // VPC configuration to access MSK
        vpcConfigurations: [{
          subnetIds: mskSubnetIds,
          securityGroupIds: [mskSecurityGroupId],
        }],
      },
    });

    flinkApp.node.addDependency(jarDeployment);

    // --- Outputs ---
    new cdk.CfnOutput(this, 'ArtifactBucketName', {
      value: artifactBucket.bucketName,
    });

    new cdk.CfnOutput(this, 'ProducerFunctionName', {
      value: producerFn.functionName,
    });

    new cdk.CfnOutput(this, 'ResolutionsTableName', {
      value: resolutionsTable.tableName,
    });
  }
}
