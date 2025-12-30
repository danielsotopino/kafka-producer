import { kafka, defaultTopic, defaultKey } from '../config/kafka.js';

class KafkaProducerService {
  constructor() {
    this.producer = kafka.producer();
    this.isConnected = false;
  }

  async connect() {
    if (this.isConnected) return;
    
    await this.producer.connect();
    this.isConnected = true;
    console.log('✅ Producer connected to Kafka');
  }

  async disconnect() {
    if (!this.isConnected) return;
    
    await this.producer.disconnect();
    this.isConnected = false;
    console.log('🔌 Producer disconnected from Kafka');
  }

  /**
   * Send a single message to Kafka
   * @param {string} message - Message content
   * @param {string} [topic] - Topic name (uses default if not provided)
   * @param {string} [key] - Optional message key for partitioning
   */
  async sendMessage(message, topic = defaultTopic, key = defaultKey) {
    await this.connect();

    const record = {
      topic,
      messages: [
        {
          key: key || defaultKey,
          value: typeof message === 'string' ? message : JSON.stringify(message),
          timestamp: Date.now().toString()
        }
      ]
    };

    console.log(`📤 Sending message to ${topic}:`, record);
    const result = await this.producer.send(record);
    console.log(`📤 Message sent to ${topic}:`, result);
    return result;
  }

  /**
   * Send multiple messages in batch
   * @param {Array<{value: any, key?: string}>} messages - Array of messages
   * @param {string} [topic] - Topic name
   */
  async sendBatch(messages, topic = defaultTopic) {
    await this.connect();

    const formattedMessages = messages.map(msg => ({
      key: msg.key || null,
      value: typeof msg.value === 'string' ? msg.value : JSON.stringify(msg.value),
      timestamp: Date.now().toString()
    }));

    const result = await this.producer.send({
      topic,
      messages: formattedMessages
    });

    console.log(`📤 Batch of ${messages.length} messages sent to ${topic}:`, result);
    return result;
  }

  /**
   * Send messages to multiple topics
   * @param {Array<{topic: string, messages: Array}>} topicMessages
   */
  async sendToMultipleTopics(topicMessages) {
    await this.connect();

    const result = await this.producer.sendBatch({
      topicMessages: topicMessages.map(tm => ({
        topic: tm.topic,
        messages: tm.messages.map(msg => ({
          key: msg.key || null,
          value: typeof msg.value === 'string' ? msg.value : JSON.stringify(msg.value),
          timestamp: Date.now().toString()
        }))
      }))
    });

    console.log('📤 Messages sent to multiple topics:', result);
    return result;
  }
}

export const producerService = new KafkaProducerService();