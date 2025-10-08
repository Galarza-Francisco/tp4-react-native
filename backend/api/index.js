const express = require('express');
const cors = require('cors');
const { Kafka } = require('kafkajs');
const crypto = require('crypto');

// Función simple para generar UUID
const uuidv4 = () => crypto.randomUUID();

const app = express();
app.use(cors());
app.use(express.json());

// Configurar Kafka
const kafka = new Kafka({
  clientId: 'api-service',
  brokers: ['localhost:9092']
});

const producer = kafka.producer();

// Conectar al producer al iniciar
let isProducerConnected = false;
producer.connect()
  .then(() => {
    isProducerConnected = true;
    console.log('✅ Kafka producer conectado');
  })
  .catch(err => {
    console.error('❌ Error conectando producer:', err);
  });

// Endpoint principal: crear transacción
app.post('/transactions', async (req, res) => {
  try {
    const { fromAccount, toAccount, amount, currency, userId } = req.body;

    // Validación simple
    if (!fromAccount || !toAccount || !amount || !userId) {
      return res.status(400).json({
        error: 'Faltan campos requeridos: fromAccount, toAccount, amount, userId'
      });
    }

    // Crear ID único para la transacción
    const transactionId = uuidv4();

    // Crear evento
    const event = {
      id: uuidv4(),
      type: 'txn.TransactionInitiated',
      version: 1,
      ts: Date.now(),
      transactionId,
      userId,
      payload: {
        fromAccount,
        toAccount,
        amount: parseFloat(amount),
        currency: currency || 'USD',
        userId
      }
    };

    console.log('📤 Publicando evento:', event.type, 'ID:', transactionId);

    // Publicar evento a Kafka
    await producer.send({
      topic: 'txn.commands',
      messages: [
        {
          key: transactionId, // Clave de partición
          value: JSON.stringify(event)
        }
      ]
    });

    console.log('✅ Evento publicado exitosamente');

    // Responder al cliente
    res.status(202).json({
      message: 'Transacción iniciada',
      transactionId,
      event
    });

  } catch (error) {
    console.error('❌ Error procesando transacción:', error);
    res.status(500).json({
      error: 'Error interno del servidor',
      details: error.message
    });
  }
});

// Endpoint de health check
app.get('/health', (req, res) => {
  res.json({
    status: 'OK',
    kafkaConnected: isProducerConnected,
    service: 'api'
  });
});

// Iniciar servidor
const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(`🚀 API Server escuchando en http://localhost:${PORT}`);
  console.log(`📋 Endpoints disponibles:`);
  console.log(`   POST http://localhost:${PORT}/transactions`);
  console.log(`   GET  http://localhost:${PORT}/health`);
});

// Manejo de cierre graceful
process.on('SIGINT', async () => {
  console.log('\n⚠️  Cerrando API server...');
  await producer.disconnect();
  process.exit(0);
});
