require('dotenv').config();

const { Kafka } = require('kafkajs');
const connectDB = require('./db');
const KafkaMessage = require('./models/KafkaMessage');

const kafka = new Kafka({
  clientId: 'tp9-consumer',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092']
});

const consumer = kafka.consumer({
  groupId: 'tp9-consumer-group'
});

const topicName = process.env.KAFKA_TOPIC || 'test-topic';

const run = async () => {
  await connectDB();

  await consumer.connect();

  console.log('Consumer Kafka connecté');

  await consumer.subscribe({
    topic: topicName,
    fromBeginning: true
  });

  console.log(`Abonnement au topic : ${topicName}`);

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const value = message.value?.toString();
      const key = message.key?.toString();

      try {
        const payload = JSON.parse(value);

        const savedMessage = await KafkaMessage.create({
          topic,
          partition,
          offset: message.offset,
          key,
          payload
        });

        console.log('Message consommé et enregistré dans MongoDB :', {
          id: savedMessage._id,
          topic,
          partition,
          offset: message.offset,
          key,
          payload
        });
      } catch (error) {
        console.error('Erreur lors du traitement du message :', error.message);
      }
    }
  });
};

run().catch((error) => {
  console.error('Erreur consumer :', error);
});