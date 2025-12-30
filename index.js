import { producerService } from './services/producer.service.js';
import { readFile } from 'fs/promises';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

async function main() {
  try {
    // Example 1: Send a simple string message
    await producerService.sendMessage('Hello Kafka!');

    // Example 2: Send a JSON message from external file
    const messagePath = join(__dirname, 'message.json');
    const messageContent = await readFile(messagePath, 'utf-8');
    const messageData = JSON.parse(messageContent);
    
    await producerService.sendMessage(messageData);

    console.log('\n✅ All messages sent successfully!');

  } catch (error) {
    console.error('❌ Error:', error.message);
  } finally {
    await producerService.disconnect();
    process.exit(0);
  }
}

// Handle graceful shutdown
process.on('SIGINT', async () => {
  console.log('\n🛑 Shutting down...');
  await producerService.disconnect();
  process.exit(0);
});

main();