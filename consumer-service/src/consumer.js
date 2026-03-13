const amqp = require('amqplib');
const express = require('express');
const pool = require('./db');
require('dotenv').config();

const app = express();
const PORT = process.env.PORT || 8081;

// Health check mapping
app.get('/health', (req, res) => {
    res.status(200).json({ status: 'UP', service: 'order-consumer' });
});

app.listen(PORT, () => {
    console.log(`Consumer Service health check listening on port ${PORT}`);
});

const EXCHANGE_NAME = 'order_events_exchange';
const MAIN_QUEUE = 'order_processing_queue';
const DLX_NAME = 'order_dlx';
const DLQ_NAME = 'order_dlq';
const MAX_RETRIES = 3;

async function sleep(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

async function startConsumer() {
    try {
        const amqpUrl = `amqp://${process.env.RABBITMQ_USER}:${process.env.RABBITMQ_PASSWORD}@${process.env.RABBITMQ_HOST}:5672`;
        const connection = await amqp.connect(amqpUrl);
        const channel = await connection.createChannel();

        // 1. Setup Dead Letter Exchange and Queue
        await channel.assertExchange(DLX_NAME, 'direct', { durable: true });
        await channel.assertQueue(DLQ_NAME, { durable: true });
        await channel.bindQueue(DLQ_NAME, DLX_NAME, '');

        // 2. Setup Main Exchange and Queue (with DLX configured)
        await channel.assertExchange(EXCHANGE_NAME, 'fanout', { durable: true });
        await channel.assertQueue(MAIN_QUEUE, {
            durable: true,
            arguments: {
                'x-dead-letter-exchange': DLX_NAME, // Route rejected messages here
                // We'll manage routing key manually to keep it simple, or leave empty for direct DLX
            }
        });
        await channel.bindQueue(MAIN_QUEUE, EXCHANGE_NAME, '');

        // Prefetch 1 message to ensure fair dispatch
        channel.prefetch(1);
        console.log('Consumer connected to RabbitMQ. Waiting for messages...');

        channel.consume(MAIN_QUEUE, async (msg) => {
            if (msg !== null) {
                try {
                    const eventData = JSON.parse(msg.content.toString());
                    console.log(`Received OrderCreated event:`, eventData);
                    
                    // Simulate processing and handle idempotency
                    await processOrder(eventData);

                    // Acknowledge success
                    channel.ack(msg);
                } catch (error) {
                    console.error('Error processing message:', error);
                    
                    // Retry Logic inside Consumer or via Nack tracking
                    const retryCount = getRetryCount(msg);

                    if (retryCount >= MAX_RETRIES) {
                        console.error(`Max retries reached. Sending to DLQ.`);
                        // Reject message, do NOT requeue -> sends to DLX
                        channel.reject(msg, false); 
                    } else {
                        console.log(`Retry attempt ${retryCount + 1}...`);
                        // Acknowledge old message and publish a new one with retry count header to end of queue,
                        // or just simple reject(requeue=true). Simple reject can cause tight loops.
                        // For this example, short sleep and re-queue explicitly or publish to wait queue.
                        // Here we simulate backoff by waiting, but this blocks the consumer.
                        // Better approach: Reject, it goes to queue again. But how to track retries?
                        // Let's manually republish with updated headers for retry count to avoid infinite loops
                        
                        // We ack the original message to remove it
                        channel.ack(msg);
                        
                        // Republish to back of queue with incremented retry count
                        const headers = msg.properties.headers || {};
                        headers['x-retry-count'] = retryCount + 1;
                        headers['x-error-reason'] = error.message;

                        await sleep((retryCount + 1) * 1000); // rudimentary backoff
                        
                        channel.publish(EXCHANGE_NAME, '', msg.content, {
                            persistent: true,
                            headers: headers
                        });
                    }
                }
            }
        });

    } catch (error) {
        console.error('Failed to connect consumer to RabbitMQ:', error);
        setTimeout(startConsumer, 5000); // Retry connection
    }
}

function getRetryCount(msg) {
    if (msg.properties.headers && msg.properties.headers['x-retry-count']) {
        return msg.properties.headers['x-retry-count'];
    }
    return 0;
}

// Ensure the processOrder respects idempotency
async function processOrder(event) {
    const { orderId } = event;
    
     // Simulate business logic
    await sleep(500);

    let connection;
    try {
        connection = await pool.getConnection();
        
        // Idempotency Check: Don't process if already PROCESSED
        const [rows] = await connection.execute('SELECT status FROM orders WHERE order_id = ?', [orderId]);
        
        if (rows.length === 0) {
            console.error(`Order ${orderId} not found in database. Possible race condition. Will rely on retry.`);
            throw new Error(`Order ${orderId} not found`);
        }
        
        if (rows[0].status === 'PROCESSED') {
            console.log(`Order ${orderId} is already processed. Skipping (Idempotent).`);
            return;
        }

        // Simulating some transient failure
        // if (Math.random() < 0.2) {
        //   throw new Error("Simulated transient network error during processing");
        // }

        // Update to PROCESSED
        await connection.execute('UPDATE orders SET status = ? WHERE order_id = ?', ['PROCESSED', orderId]);
        console.log(`Successfully processed order: ${orderId}`);

    } finally {
        if (connection) {
            connection.release();
        }
    }
}

// Start consumer if not in test env
if (process.env.NODE_ENV !== 'test') {
    startConsumer();
}

module.exports = { startConsumer, processOrder, app };
