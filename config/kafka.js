import { Kafka, logLevel } from 'kafkajs';
import dotenv from 'dotenv';

dotenv.config();

const brokers = process.env.KAFKA_BROKERS?.split(',') || ['localhost:9092'];
const clientId = process.env.KAFKA_CLIENT_ID || 'my-producer';

const kafkaConfig = {
  clientId,
  brokers,
  logLevel: logLevel.INFO,
  retry: {
    initialRetryTime: 100,
    retries: 8
  }
};

// Add SASL auth if credentials are provided
if (process.env.KAFKA_SASL_USERNAME && process.env.KAFKA_SASL_PASSWORD) {
  kafkaConfig.ssl = true;
  kafkaConfig.sasl = {
    mechanism: 'plain',
    username: process.env.KAFKA_SASL_USERNAME,
    password: process.env.KAFKA_SASL_PASSWORD
  };
}

export const kafka = new Kafka(kafkaConfig);
export const defaultTopic = process.env.KAFKA_TOPIC || 'my-topic';
export const defaultKey = process.env.KAFKA_KEY || 'default-key';
