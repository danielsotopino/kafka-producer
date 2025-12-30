# Kafka Producer - Node.js

Aplicación simple para enviar mensajes a Apache Kafka usando KafkaJS.

## Requisitos

- Node.js 18+
- Docker (para Kafka local)

## Instalación

```bash
npm install
cp .env.example .env
```

## Levantar Kafka local

```bash
docker-compose up -d
```

Kafka estará disponible en `localhost:9092` y la UI en `http://localhost:8080`.

## Uso

```bash
npm start
```

La aplicación envía dos tipos de mensajes:
1. Un mensaje simple de texto ("Hello Kafka!")
2. Un mensaje JSON complejo cargado desde el archivo `message.json`

### Mensajes desde archivo JSON

El mensaje JSON se carga desde el archivo `message.json` ubicado en la raíz del proyecto. Puedes modificar este archivo para cambiar el contenido del mensaje sin necesidad de editar el código.

El archivo `message.json` contiene un ejemplo de evento de transacción con la siguiente estructura:
- `eventVersion`: Versión del evento
- `transactionId`: ID de la transacción
- `eventType`: Tipo de evento
- `tenantId`: ID del tenant
- `eventDateTime`: Fecha y hora del evento
- `userInfo`: Información del usuario
- `details`: Detalles de la transacción
- `sessionContext`: Contexto de la sesión
- `result`: Resultado de la operación

## API del Servicio

```javascript
import { producerService } from './services/producer.service.js';

// Mensaje simple
await producerService.sendMessage('Hello!');

// JSON con topic específico
await producerService.sendMessage({ data: 'value' }, 'my-topic');

// Con key para particionamiento
await producerService.sendMessage(data, 'topic', 'partition-key');

// Batch de mensajes
await producerService.sendBatch([
  { value: { id: 1 } },
  { value: { id: 2 }, key: 'key-2' }
], 'topic');

// Múltiples topics
await producerService.sendToMultipleTopics([
  { topic: 'topic-1', messages: [{ value: 'msg1' }] },
  { topic: 'topic-2', messages: [{ value: 'msg2' }] }
]);
```

## Variables de Entorno

| Variable | Default | Descripción |
|----------|---------|-------------|
| `KAFKA_BROKERS` | localhost:9092 | Brokers separados por coma |
| `KAFKA_CLIENT_ID` | my-producer | ID del cliente |
| `KAFKA_TOPIC` | my-topic | Topic por defecto |
| `KAFKA_SASL_USERNAME` | - | Usuario SASL (opcional) |
| `KAFKA_SASL_PASSWORD` | - | Password SASL (opcional) |