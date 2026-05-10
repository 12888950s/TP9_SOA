require('dotenv').config();

const express = require('express');
const connectDB = require('./db');
const KafkaMessage = require('./models/KafkaMessage');

const app = express();
const PORT = process.env.PORT || 3000;

app.use(express.json());

connectDB();

app.get('/', (req, res) => {
  res.json({
    message: 'TP9 Kafka - API REST avec MongoDB',
    endpoints: {
      allMessages: 'GET /messages',
      oneMessage: 'GET /messages/:id'
    }
  });
});

app.get('/messages', async (req, res) => {
  try {
    const messages = await KafkaMessage.find()
      .sort({ createdAt: -1 });

    res.json(messages);
  } catch (error) {
    res.status(500).json({
      error: 'Erreur lors de la récupération des messages',
      details: error.message
    });
  }
});

app.get('/messages/:id', async (req, res) => {
  try {
    const message = await KafkaMessage.findById(req.params.id);

    if (!message) {
      return res.status(404).json({
        error: 'Message non trouvé'
      });
    }

    res.json(message);
  } catch (error) {
    res.status(500).json({
      error: 'Erreur lors de la récupération du message',
      details: error.message
    });
  }
});

app.listen(PORT, () => {
  console.log(`API REST démarrée sur http://localhost:${PORT}`);
});