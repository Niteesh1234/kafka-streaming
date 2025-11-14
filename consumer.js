const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'apple-sale-consumer',
  brokers: ['localhost:9092']
});

const consumer = kafka.consumer({ groupId: 'apple-sales-group' });
const topic = 'apple-sales';

// Map to store aggregated totals: key = "region:variety", value = total sales amount
const salesAggregates = new Map();

async function run() {
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const sale = JSON.parse(message.value.toString());
      console.log('Consumed sale:', sale);

      // Aggregate totals
      const key = `${sale.region}:${sale.variety}`;
      const currentTotal = salesAggregates.get(key) || 0;
      salesAggregates.set(key, currentTotal + sale.total);

      // Print current aggregates every 5 sales
      if (salesAggregates.size % 5 === 0) {
        printAggregates();
      }
    },
  });
}

function printAggregates() {
  console.log('\n=== Sales Aggregates by Region and Variety ===');
  console.log('Format: Region:Variety -> Total Sales');
  console.log('--------------------------------------------');

  // Sort by total sales descending
  const sorted = Array.from(salesAggregates.entries())
    .sort((a, b) => b[1] - a[1]);

  sorted.forEach(([key, total]) => {
    console.log(`${key} -> $${total.toFixed(2)}`);
  });
  console.log('============================================\n');
}

process.on('SIGINT', () => {
  printAggregates();
  process.exit(0);
});

run().catch(console.error);
