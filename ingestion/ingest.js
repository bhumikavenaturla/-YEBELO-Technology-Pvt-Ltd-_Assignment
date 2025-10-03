const fs = require('fs');
const { Kafka } = require('kafkajs');
const parse = require('csv-parse');

if (process.argv.length < 3) {
  console.error('Usage: node ingest.js ../trades_data.csv');
  process.exit(1);
}

const csvFile = process.argv[2];

async function run() {
  const kafka = new Kafka({ brokers: ['localhost:9092'] });
  const producer = kafka.producer();
  await producer.connect();

  const parser = fs.createReadStream(csvFile).pipe(parse({ columns: true, skip_empty_lines: true }));

  for await (const record of parser) {
    // convert fields as needed; send JSON string
    await producer.send({
      topic: 'trade-data',
      messages: [{ value: JSON.stringify(record) }],
    });
    console.log('Published trade', record.transaction_signature);
    // small delay to simulate streaming
    await new Promise(r => setTimeout(r, 50));
  }

  await producer.disconnect();
  console.log('Finished ingestion');
}

run().catch(err => { console.error(err); process.exit(1); });
