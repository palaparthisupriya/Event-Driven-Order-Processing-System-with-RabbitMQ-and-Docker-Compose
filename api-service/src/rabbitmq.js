const amqp = require('amqplib');
require('dotenv').config();

let channel = null;
const EXCHANGE_NAME = 'order_events_exchange';

async function connectRabbitMQ() {
    try {
        const amqpUrl = `amqp://${process.env.RABBITMQ_USER}:${process.env.RABBITMQ_PASSWORD}@${process.env.RABBITMQ_HOST}:5672`;
        const connection = await amqp.connect(amqpUrl);
        channel = await connection.createChannel();
        await channel.assertExchange(EXCHANGE_NAME, 'fanout', { durable: true });
        console.log('Connected to RabbitMQ and exchange initialized');
    } catch (error) {
        console.error('Failed to connect to RabbitMQ:', error);
        // Retry connection logic could be added here
        setTimeout(connectRabbitMQ, 5000);
    }
}

async function publishOrderCreatedContent(event) {
    if (!channel) {
        console.error('RabbitMQ channel not established. Cannot publish event.');
        throw new Error('Message broker connection not available');
    }
    
    try {
        const message = Buffer.from(JSON.stringify(event));
        const published = channel.publish(EXCHANGE_NAME, '', message, { persistent: true });
        if (published) {
             console.log(`Event published successfully: ${JSON.stringify(event)}`);
        } else {
             console.error('Channel buffer full, failed to publish immediately.');
             // Handle backpressure
        }
    } catch (error) {
        console.error('Error publishing event:', error);
        throw error;
    }
}

module.exports = {
    connectRabbitMQ,
    publishOrderCreatedContent
};
