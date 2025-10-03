const express = require('express');
const { Kafka } = require('kafkajs');

const app = express();
const PORT = process.env.PORT || 4000;

const kafka = new Kafka({ brokers: ['localhost:9092'] });
const consumer = kafka.consumer({ groupId: 'sse-group' });

let clients = [];

app.get('/events', (req, res) => {
  res.set({
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    Connection: 'keep-alive',
  });
  res.flushHeaders();

  res.write('retry: 10000\n\n');

  clients.push(res);
  req.on('close', () => {
    clients = clients.filter(c => c !== res);
  });
});

async function run() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'rsi-data', fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const payload = message.value.toString();
      // broadcast to SSE clients
      clients.forEach(res => res.write(`data: ${payload}\n\n`));
    }
  });

  app.listen(PORT, () => console.log('SSE server listening on', PORT));
}

run().catch(console.error);
