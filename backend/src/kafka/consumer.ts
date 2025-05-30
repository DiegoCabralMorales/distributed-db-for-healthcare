import { Kafka, Consumer } from 'kafkajs';
import { db } from '../db/db';
import { Message } from '../types/kafkaMessage';
import { Medicine } from '../types/medicine';
import { PrescriptionDeliveryParams } from '../types/prescription';
import * as prescriptionHandler from '../handlers/prescriptionHandler';
import * as medicineHandler from '../handlers/medicineHandler';

const kafka = new Kafka({
  clientId: 'stock-consumer',
  brokers: ['localhost:9092'],
});

const consumer: Consumer = kafka.consumer({ groupId: 'stock-group' });
const RESPONSE_TOPIC = 'responses';

// Helper para enviar respostas
async function sendKafkaResponse(correlationId: string, data: any) {
  const producer = kafka.producer();
  try {
    await producer.connect();
    await producer.send({
      topic: RESPONSE_TOPIC,
      messages: [{
        value: JSON.stringify({
          correlationId,
          data,
          timestamp: Date.now()
        })
      }]
    });
  } finally {
    await producer.disconnect();
  }
}

// Roteador principal de mensagens
async function routeMessage(event: Message) {
  switch (`${event.entity}:${event.action}`) {
    // Prescription
    case 'prescription:insert':
      return await prescriptionHandler.insertPrescription(event.payload as PrescriptionDeliveryParams);
    case  'prescription:get':
      const prescriptionId = event.payload?.id ? Number(event.payload.id) : undefined;
    return await prescriptionHandler.getPrescription(prescriptionId);
    // Medicine
    case 'medicine:get':
      // Validação do payload (opcional)
      if (event.payload && typeof event.payload.productId !== 'number' && event.payload.productId !== undefined
        && event.payload.productId !== null) {
        throw new Error('Payload inválido para medicine:get. Esperado: { productId?: number }');
      }
      // Passa um objeto vazio se payload for undefined, e então faz a asserção de tipo
      return await medicineHandler.getMedicines((event.payload || {}));

    case 'medicine:insert':
      // Verificação básica se o payload existe
      if (!event.payload) {
        throw new Error('Payload obrigatório para medicine:create.');
      }
      // Asserção de tipo. Considere validação mais robusta se necessário.
      return await medicineHandler.createMedicine(event.payload as Omit<Medicine, 'id'>);

    // Spark
    case 'spark_action_counts:get':
        const sparkCounts = await db.query('SELECT entity_action, count, last_update FROM spark_action_counts ORDER BY entity_action');
        return sparkCounts;
      
    // Operações CRUD genéricas (fallback)
    default:
      if (event.topic === 'read' && event.entity) {
        const results = await db.query(`SELECT * FROM ${event.entity}`);
        return results;
      }
      throw new Error(`Operação não suportada ou mal formatada: ${event.entity}:${event.action}`);
  }
}

export async function startConsumer() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'stock-events', fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const raw = message.value?.toString();
      if (!raw) return;

      const event: Message = JSON.parse(raw);
      console.log(`[Consumer] Nova mensagem - ${event.entity}:${event.action}`);

      try {
        const response = await routeMessage(event);
        await sendKafkaResponse(event.correlationId, response);
      } catch (err) {
        console.error(`[Consumer] Erro ao processar ${event.entity}:${event.action}`, err);
        await sendKafkaResponse(event.correlationId, { 
          error: err,
          stack: process.env.NODE_ENV === 'development' ? err : undefined
        });
      }
    }
  });

  console.log('[Consumer] Iniciado e ouvindo mensagens...');
}