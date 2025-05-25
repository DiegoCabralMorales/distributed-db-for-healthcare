import { Kafka } from 'kafkajs';
import { Message } from '../types/kafkaMessage';

const kafka = new Kafka({
  clientId: 'stock-producer',
  brokers: ['localhost:9092'],
});

const producer = kafka.producer();

export async function connectKafkaProducer() {
  await producer.connect();
  console.log('[Kafka] Producer conectado');
}

export async function sendMessage(message: Message) {
  console.log(`Mensagem chegou no sender ${message}`)
  await producer.send({
    topic: 'stock-events', // único tópico de envio
    messages: [
      {
        value: JSON.stringify({
          ...message,
          timestamp: Date.now(),
        }),
      },
    ],
  });
}
