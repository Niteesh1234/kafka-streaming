const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'apple-sales-admin',
  brokers: ['localhost:9092']
});

const admin = kafka.admin();

async function createTopic() {
  await admin.connect();

  const topic = 'apple-sales';

  await admin.createTopics({
    topics: [{
      topic,
      numPartitions: 1,
      replicationFactor: 1
    }]
  });

  console.log(`Topic '${topic}' created successfully`);
  await admin.disconnect();
}

createTopic().catch(console.error);
