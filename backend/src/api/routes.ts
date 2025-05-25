import express, { Router, Request, Response } from 'express';
import { sendMessage } from '../kafka/producer';
import { Kafka, Consumer } from 'kafkajs';
import { v4 as uuidv4 } from 'uuid';
import { Message } from '../types/kafkaMessage';

const router: Router = express.Router();
const kafka = new Kafka({ clientId: 'api-client', brokers: ['localhost:9092'] });

const RESPONSE_TOPIC = 'responses';

// Consumidor único para escutar respostas
const consumer: Consumer = kafka.consumer({ groupId: 'api-response-group' });

let isConsumerStarted = false;

// Map de correlationId para resolvers de Promise
const pendingResponses = new Map<string, (value: any) => void>();

// Start consumer para respostas
async function startResponseConsumer() {
  if (isConsumerStarted) return; // evita múltiplas conexões

  await consumer.connect();
  await consumer.subscribe({ topic: RESPONSE_TOPIC, fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const raw = message.value?.toString();
      if (!raw) return;

      const response = JSON.parse(raw);
      const { correlationId, data } = response;

      // Se existir Promise pendente para essa correlationId, resolve ela
      const resolve = pendingResponses.get(correlationId);
      if (resolve) {
        resolve(data);
        pendingResponses.delete(correlationId);
      }
    }
  });

  isConsumerStarted = true;
  console.log('[API] Response consumer started');
}

// Função auxiliar para enviar mensagem e esperar resposta
async function sendMessageAndWaitResponse(message: Message, correlationId: string, timeout = 5000) {
  await sendMessage(message);

  // Garante que o consumer está rodando para receber a resposta
  await startResponseConsumer();

  return new Promise((resolve, reject) => {
    pendingResponses.set(correlationId, resolve);

    setTimeout(() => {
      if (pendingResponses.has(correlationId)) {
        pendingResponses.delete(correlationId);
        reject(new Error('Timeout waiting for Kafka response'));
      }
    }, timeout);
  });
}


// routes

// GET /medicines?productId=optional
router.get('/medicines', async (req: Request, res: Response) => {
  try {
    const productId = req.query.productId ? Number(req.query.productId) : null;
    const correlationId = uuidv4();

    const message: Message = {
      action: 'get',
      entity: 'medicine',
      topic: 'read',
      objectId: productId,
      correlationId,
      timestamp: Date.now()
    };

    const data = await sendMessageAndWaitResponse(message, correlationId);
    res.json(data);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'Erro ao buscar medicamentos' });
  }
});

// POST /prescription/execute
router.post('/prescription/execute', async (req: Request, res: Response) => {
  try {
    const correlationId = uuidv4();
    const message : Message = {
      action: 'insert',
      entity: 'prescription',
      topic: 'write',
      payload: req.body,
      correlationId,
      objectId: null,
      timestamp: Date.now()
    };

    const data = await sendMessageAndWaitResponse(message, correlationId);
    res.json(data);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'Erro ao executar prescrição' });
  }
});

// POST /prescription (criar prescrição)
router.post('/prescription', async (req: Request, res: Response) => {
  try {
    const correlationId = uuidv4();
    const message: Message = {
      action: 'insert',
      entity: 'prescription',
      topic: 'write',
      payload: req.body,
      correlationId,
      objectId: null,
      timestamp: Date.now()
    };

    const data = await sendMessageAndWaitResponse(message, correlationId);
    res.json(data);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'Erro ao criar prescrição' });
  }
});

// GET /prescription?id=number
router.get('/prescription', async (req: Request, res: Response) => {
  try {
    const productId = req.query.id ? Number(req.query.id) : null;
    const correlationId = uuidv4();

    const message: Message = {
      action: 'get',
      entity: 'prescription',
      topic: 'read',
      objectId: productId,
      correlationId,
      timestamp: Date.now()
    };

    const data = await sendMessageAndWaitResponse(message, correlationId);
    res.json(data);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'Erro ao buscar prescrição' });
  }
});

// CRUD de /medicines - POST (criar)
router.post('/medicines', async (req: Request, res: Response) => {
  try {
    const correlationId = uuidv4();

    const message: Message = {
      action: 'insert',
      entity: 'medicine',
      topic: 'write',
      payload: req.body,
      correlationId,
      objectId: null,
      timestamp: Date.now()
    };

    const data = await sendMessageAndWaitResponse(message, correlationId);
    res.json(data);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'Erro ao criar medicamento' });
  }
});

// CRUD de /medicines - PUT (atualizar)
router.put('/medicines', async (req: Request, res: Response) => {
  try {
    const { productId, ...payload } = req.body;

    if (!productId) {
      res.status(400).json({ error: 'productId é obrigatório para atualizar' });
      return;
    }

    const correlationId = uuidv4();

    const message: Message = {
      action: 'update',
      entity: 'medicine',
      topic: 'write',
      objectId: productId,
      payload,
      correlationId,
      timestamp: Date.now()
    };

    const data = await sendMessageAndWaitResponse(message, correlationId);
    res.json(data);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'Erro ao atualizar medicamento' });
  }
});

export default router;