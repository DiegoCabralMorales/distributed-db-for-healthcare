import express from 'express';
import routes from './api/routes';
import { startConsumer } from './kafka/consumer';
import { connectKafkaProducer } from './kafka/producer';
import { collectDefaultMetrics, register } from 'prom-client';
import cors from 'cors';

const app = express();
app.use(express.json());

app.use(express.urlencoded({ extended: true }));
app.use(cors());
// Inicia a coleta de métricas padrão (CPU, Memória, etc.)
collectDefaultMetrics();

// Define a rota /metrics para o Prometheus
app.get('/metrics', async (req, res) => {
  try {
    res.set('Content-Type', register.contentType);
    res.end(await register.metrics());
  } catch (ex) {
    console.error("Erro ao coletar métricas:", ex);
    res.status(500).end(ex);
  }
});

app.use(routes);

const PORT = 8080;

app.listen(PORT, async () => {
  console.log(`API rodando na porta ${PORT}`);
  console.log(`Métricas disponíveis em http://localhost:${PORT}/metrics`);
  await connectKafkaProducer();
  await startConsumer();
});
