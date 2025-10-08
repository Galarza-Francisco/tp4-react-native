const { Kafka } = require('kafkajs');
const crypto = require('crypto');

const uuidv4 = () => crypto.randomUUID();

// Configurar Kafka
const kafka = new Kafka({
  clientId: 'orchestrator-service',
  brokers: ['localhost:9092']
});

const consumer = kafka.consumer({ groupId: 'orchestrator-group' });
const producer = kafka.producer();

// Estado en memoria de transacciones (simplificado)
const transactions = new Map();

// Función para crear evento
function createEvent(type, transactionId, userId, payload) {
  return {
    id: uuidv4(),
    type,
    version: 1,
    ts: Date.now(),
    transactionId,
    userId,
    payload
  };
}

// Función para publicar evento
async function publishEvent(topic, event) {
  await producer.send({
    topic,
    messages: [
      {
        key: event.transactionId,
        value: JSON.stringify(event)
      }
    ]
  });
  console.log(`✅ Evento publicado: ${event.type}`);
}

// Simular reserva de fondos (siempre exitoso)
async function reserveFunds(transaction) {
  console.log('💰 Reservando fondos...');

  const event = createEvent(
    'txn.FundsReserved',
    transaction.id,
    transaction.userId,
    {
      ok: true,
      holdId: uuidv4(),
      amount: transaction.amount
    }
  );

  await publishEvent('txn.events', event);
  return event.payload;
}

// Simular chequeo de fraude
async function checkFraud(transaction) {
  console.log('🔍 Verificando fraude...');

  // Si el monto es > 10000, se considera riesgo ALTO
  const risk = transaction.amount > 10000 ? 'HIGH' : 'LOW';

  const event = createEvent(
    'txn.FraudChecked',
    transaction.id,
    transaction.userId,
    { risk }
  );

  await publishEvent('txn.events', event);
  return event.payload;
}

// Confirmar transacción (commit)
async function commitTransaction(transaction) {
  console.log('✅ Confirmando transacción...');

  const event = createEvent(
    'txn.Committed',
    transaction.id,
    transaction.userId,
    { ledgerTxId: uuidv4() }
  );

  await publishEvent('txn.events', event);
  return event.payload;
}

// Revertir transacción (rollback)
async function reverseTransaction(transaction, reason) {
  console.log('❌ Revirtiendo transacción...');

  const event = createEvent(
    'txn.Reversed',
    transaction.id,
    transaction.userId,
    { reason }
  );

  await publishEvent('txn.events', event);
  return event.payload;
}

// Notificar usuario
async function notifyUser(transaction) {
  console.log('📧 Notificando usuario...');

  const event = createEvent(
    'txn.Notified',
    transaction.id,
    transaction.userId,
    { channels: ['email', 'push'] }
  );

  await publishEvent('txn.events', event);
  return event.payload;
}

// Procesar comando de transacción iniciada
async function processTransactionInitiated(message) {
  const { transactionId, userId, payload } = message;

  console.log(`\n🎬 Procesando transacción ${transactionId}`);

  // Guardar en memoria
  transactions.set(transactionId, {
    id: transactionId,
    userId,
    ...payload,
    status: 'processing'
  });

  try {
    const transaction = transactions.get(transactionId);

    // Paso 1: Reservar fondos
    const fundsResult = await reserveFunds(transaction);
    if (!fundsResult.ok) {
      throw new Error('No se pudieron reservar fondos');
    }

    // Paso 2: Verificar fraude
    const fraudResult = await checkFraud(transaction);

    // Paso 3: Decidir commit o reverse según el riesgo
    if (fraudResult.risk === 'HIGH') {
      await reverseTransaction(transaction, 'Transacción de alto riesgo detectada');
      transactions.get(transactionId).status = 'reversed';
    } else {
      await commitTransaction(transaction);
      transactions.get(transactionId).status = 'committed';

      // Paso 4: Notificar
      await notifyUser(transaction);
    }

    console.log(`✅ Transacción ${transactionId} completada: ${transactions.get(transactionId).status}`);

  } catch (error) {
    console.error(`❌ Error procesando transacción ${transactionId}:`, error.message);

    // Enviar a DLQ (Dead Letter Queue)
    const dlqEvent = {
      originalMessage: message,
      error: error.message,
      timestamp: Date.now()
    };

    await producer.send({
      topic: 'txn.dlq',
      messages: [{ value: JSON.stringify(dlqEvent) }]
    });

    console.log('💀 Evento enviado a DLQ');
  }
}

// Función principal
async function run() {
  try {
    console.log('🚀 Iniciando Orchestrator...');

    // Conectar producer y consumer
    await producer.connect();
    await consumer.connect();
    console.log('✅ Conectado a Kafka');

    // Suscribirse al topic de comandos
    await consumer.subscribe({ topic: 'txn.commands', fromBeginning: false });
    console.log('📥 Escuchando topic: txn.commands\n');

    // Procesar mensajes
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const event = JSON.parse(message.value.toString());

        console.log(`📨 Mensaje recibido: ${event.type}`);

        // Procesar según el tipo de evento
        if (event.type === 'txn.TransactionInitiated') {
          await processTransactionInitiated(event);
        }
      }
    });

  } catch (error) {
    console.error('❌ Error fatal:', error);
    process.exit(1);
  }
}

// Manejo de cierre graceful
process.on('SIGINT', async () => {
  console.log('\n⚠️  Cerrando Orchestrator...');
  await consumer.disconnect();
  await producer.disconnect();
  process.exit(0);
});

// Iniciar
run();
