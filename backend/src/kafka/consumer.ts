import { Kafka, Consumer } from 'kafkajs';
import { getAll, query, insert, update } from '../db/db'; // Funções do banco
import { Message } from '../types/kafkaMessage';

const kafka = new Kafka({
  clientId: 'stock-consumer',
  brokers: ['localhost:9092'],
});

const consumer: Consumer = kafka.consumer({ groupId: 'stock-group' });
const RESPONSE_TOPIC = 'responses';

async function sendResponse(correlationId: string, data: any) {
  const producer = kafka.producer();
  await producer.connect();
  await producer.send({
    topic: RESPONSE_TOPIC,
    messages: [
      {
        value: JSON.stringify({
          correlationId,
          data,
          timestamp: Date.now(),
        }),
      },
    ],
  });
  await producer.disconnect();
}

async function handleRead(event: Message) {
  let result;
  if (event.objectId !== null) {
    const qr = await query(
      `SELECT * FROM ${event.entity} WHERE id = $1`,
      [event.objectId]
    );
    result = qr.rows[0] ?? null;
  } else {
    result = await getAll<any>(event.entity);
  }
  return result;
}

async function handleWrite(event: Message) {
  if (event.action === 'insert' && event.payload) {
    const { columns, values } = event.payload;
    const inserted = await insert(event.entity, columns, values);
    return inserted;
  } else if (
    event.action === 'update' &&
    event.objectId !== null &&
    event.payload
  ) {
    const updated = await update(
      event.entity,
      event.payload,
      'id = $1',
      [event.objectId]
    );
    return updated[0];
  }
  // Você pode adicionar delete ou outras ações aqui
  return null;
}

export async function startConsumer() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'stock-events', fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const raw = message.value?.toString();
      if (!raw) return;

      const event: Message = JSON.parse(raw);
      let responseData: any;

      try {
        if (event.topic === 'read') {
          responseData = await handleRead(event);
        } else if (event.topic === 'write') {
          responseData = await handleWrite(event);
        } else {
          throw new Error(`Unknown topic type: ${event.topic}`);
        }

        await sendResponse(event.correlationId, responseData);
      } catch (err) {
        console.error('[Consumer] Error processing event:', err);
        await sendResponse(event.correlationId, { error: String(err) });
      }
    },
  });

  console.log('[Consumer] Listening for events...');
}
