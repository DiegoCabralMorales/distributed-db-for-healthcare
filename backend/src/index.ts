import express from 'express';
import routes from './api/routes';
import { startConsumer } from './kafka/consumer';
import { connectKafkaProducer } from './kafka/producer';

const app = express();
app.use(express.json());
app.use(routes);

const PORT = 3000;

app.listen(PORT, async () => {
  console.log(`API rodando na porta ${PORT}`);
  await connectKafkaProducer();
  await startConsumer();
});
