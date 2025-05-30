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
  if (isConsumerStarted) {
    console.log("[Consumer] Já iniciado, ignorando...");
    return;
  }

  try {
    console.log("[Consumer] Conectando ao Kafka...");
    await consumer.connect();
    console.log("[Consumer] Conectado com sucesso!");

    console.log(`[Consumer] Inscrevendo no tópico: ${RESPONSE_TOPIC}`);
    await consumer.subscribe({ topic: RESPONSE_TOPIC, fromBeginning: true }); // Mude para `true` para pegar mensagens antigas
    console.log("[Consumer] Inscrito no tópico!");

    console.log("[Consumer] Iniciando consumo...");
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        console.log(`[Consumer] Mensagem recebida - Tópico: ${topic}, Partição: ${partition}`);
        const raw = message.value?.toString();
        console.log("[Consumer] Conteúdo:", raw);

        if (!raw) {
          console.log("[Consumer] Mensagem vazia, ignorando...");
          return;
        }

        try {
          const response = JSON.parse(raw);
          const { correlationId, data } = response;
          console.log(`[Consumer] CorrelationId: ${correlationId}`);

          const resolve = pendingResponses.get(correlationId);
          if (resolve) {
            resolve(data);
            pendingResponses.delete(correlationId);
            console.log(`[Consumer] Promise resolvida para: ${correlationId}`);
          } else {
            console.error(`[Consumer] CorrelationId não encontrada: ${correlationId}`);
          }
        } catch (err) {
          console.error("[Consumer] Erro ao processar mensagem:", err);
        }
      },
    });

    isConsumerStarted = true;
    console.log("[Consumer] Consumer iniciado com sucesso!");
  } catch (err) {
    console.error("[Consumer] Erro ao iniciar consumer:", err);
  }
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

// GET /medicines?id=optional
router.get('/medicine', async (req: Request, res: Response) => {
  try {
    const idParam = req.query.id ? Number(req.query.id) : null;
    const correlationId = uuidv4();

    const message: Message = {
      action: 'get',
      entity: 'medicine',
      topic: 'read',
      payload: {productId: idParam},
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
router.post('/prescription/insert', async (req: Request, res: Response) => {
  try {
    const {patientRg, medicineId,  pharmacistRg , quantity } = req.body;
    const correlationId = uuidv4();

    const message: Message = {
      action: 'insert',
      entity: 'prescription',
      topic: 'write',
      payload: {
        patientRg,
        medicineId,
        pharmacistRg,
        quantity,
      },
      correlationId,
      timestamp: Date.now()
    };
    

    const data = await sendMessageAndWaitResponse(message, correlationId);
    res.json(data);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: err });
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
      payload: {id: productId},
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
router.post('/medicine/insert', async (req: Request, res: Response) => {
  try {
    const correlationId = uuidv4();
    const payload = {
      tarja: req.body.tarja || 'Sem tarja',
      substancia: req.body.substancia,
      cnpj: req.body.cnpj,
      laboratorio: req.body.laboratorio,
      ggrem: req.body.ggrem,
      registro: req.body.registro || req.body.anvisaCode || '',
      apresentacao: req.body.apresentacao || req.body.form || ''
    };

    const message: Message = {
      action: 'insert',
      entity: 'medicine',
      topic: 'write',
      payload,
      correlationId,
      timestamp: Date.now()
    };

    const data = await sendMessageAndWaitResponse(message, correlationId);
    res.status(201).json(data);
    
  } catch (err) {
    console.error('Erro no medicine/insert:', err);
    res.status(500).json({ 
      error: 'Erro ao criar medicamento',
      details: err 
    });
  }
});

router.get('/admin/spark-counts', async (req: Request, res: Response) => {
  try {
    const correlationId = uuidv4();
    const message: Message = {
      action: 'get',
      entity: 'spark_action_counts', // Usaremos esta entidade no consumer
      topic: 'read', // É uma operação de leitura
      payload: {}, // Não precisamos de payload para buscar tudo
      correlationId,
      timestamp: Date.now()
    };

    const data = await sendMessageAndWaitResponse(message, correlationId);
    res.json(data);
  } catch (err) {
    console.error('Erro ao buscar contagens do Spark:', err);
    res.status(500).json({ error: 'Erro ao buscar contagens do Spark', details: err });
  }
});

export default router;