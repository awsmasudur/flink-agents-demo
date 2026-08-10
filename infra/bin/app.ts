#!/usr/bin/env node
import 'source-map-support/register';
import * as cdk from 'aws-cdk-lib';
import { FlinkAgentStack } from '../lib/flink-agent-stack';

const app = new cdk.App();
new FlinkAgentStack(app, 'FlinkAgentStack', {
  env: {
    region: process.env.CDK_DEFAULT_REGION || 'us-east-1',
    account: process.env.CDK_DEFAULT_ACCOUNT,
  },
});
