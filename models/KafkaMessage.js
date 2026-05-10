const mongoose = require('mongoose');

const kafkaMessageSchema = new mongoose.Schema(
  {
    topic: {
      type: String,
      required: true
    },
    partition: {
      type: Number,
      required: true
    },
    offset: {
      type: String,
      required: true
    },
    key: {
      type: String
    },
    payload: {
      type: Object,
      required: true
    }
  },
  {
    timestamps: true
  }
);

module.exports = mongoose.model('KafkaMessage', kafkaMessageSchema);