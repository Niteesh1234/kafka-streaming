const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'apple-sale-producer',
  brokers: ['localhost:9092']
});

const producer = kafka.producer();
const topic = 'apple-sales';

const regions = ['North', 'South', 'East', 'West'];
const varieties = ['Gala', 'Fuji', 'Honeycrisp', 'Granny Smith'];

function generateSale() {
  const region = regions[Math.floor(Math.random() * regions.length)];
  const variety = varieties[Math.floor(Math.random() * varieties.length)];
  const quantity = Math.floor(Math.random() * 100) + 1;
  const price = parseFloat((Math.random() * 4.5 + 0.5).toFixed(2)); // 0.5 to 5.0
  const total = parseFloat((quantity * price).toFixed(2));

  return {
    region,
    variety,
    quantity,
    price,
    total,
    timestamp: new Date().toISOString()
  };
}

async function run() {
  await producer.connect();

  setInterval(async () => {
    const sale = generateSale();
    const message = {
      value: JSON.stringify(sale)
    };

    await producer.send({
      topic,
      messages: [message]
    });

    console.log('Produced sale:', sale);
  }, 1000); // Produce one sale per second
}

run().catch(console.error);
