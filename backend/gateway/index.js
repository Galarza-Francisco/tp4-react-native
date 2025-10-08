const WebSocket = require('ws');
const { Kafka } = require('kafkajs');

// Configurar Kafka
const kafka = new Kafka({
  clientId: 'gateway-service',
  brokers: ['localhost:9092']
});

const consumer = kafka.consumer({ groupId: 'gateway-group' });

// Crear servidor WebSocket
const wss = new WebSocket.Server({ port: 8080 });

// Array para guardar clientes conectados
const clients = new Set();

// Cuando un cliente se conecta
wss.on('connection', (ws) => {
  console.log('✅ Nuevo cliente conectado');
  clients.add(ws);

  // Mensaje de bienvenida
  ws.send(JSON.stringify({
    type: 'connection',
    message: 'Conectado al Gateway de Eventos Bancarios'
  }));

  // Cuando el cliente se desconecta
  ws.on('close', () => {
    console.log('❌ Cliente desconectado');
    clients.delete(ws);
  });

  // Manejo de errores
  ws.on('error', (error) => {
    console.error('❌ Error WebSocket:', error.message);
    clients.delete(ws);
  });
});

// Función para enviar evento a todos los clientes
function broadcastEvent(event) {
  const message = JSON.stringify(event);

  clients.forEach((client) => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(message);
    }
  });

  console.log(`📤 Evento enviado a ${clients.size} cliente(s): ${event.type}`);
}

// Función principal
async function run() {
  try {
    console.log('🚀 Iniciando Gateway WebSocket...');

    // Conectar consumer de Kafka
    await consumer.connect();
    console.log('✅ Conectado a Kafka');

    // Suscribirse al topic de eventos
    await consumer.subscribe({ topic: 'txn.events', fromBeginning: false });
    console.log('📥 Escuchando topic: txn.events');
    console.log(`🌐 WebSocket Server escuchando en ws://localhost:8080\n`);

    // Procesar mensajes de Kafka
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const event = JSON.parse(message.value.toString());

        console.log(`📨 Evento recibido de Kafka: ${event.type}`);

        // Reenviar evento a todos los clientes WebSocket
        broadcastEvent(event);
      }
    });

  } catch (error) {
    console.error('❌ Error fatal:', error);
    process.exit(1);
  }
}

// Manejo de cierre graceful
process.on('SIGINT', async () => {
  console.log('\n⚠️  Cerrando Gateway...');

  // Cerrar todos los clientes WebSocket
  clients.forEach((client) => {
    client.close();
  });

  // Cerrar servidor WebSocket
  wss.close();

  // Desconectar Kafka
  await consumer.disconnect();

  process.exit(0);
});

// Iniciar
run();
