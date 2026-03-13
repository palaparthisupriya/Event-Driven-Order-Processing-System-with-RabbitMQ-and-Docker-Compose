const express = require('express');
const cors = require('cors');
const { connectRabbitMQ } = require('./rabbitmq');
const orderRoutes = require('./routes/orderRoutes');

const app = express();
const PORT = process.env.API_PORT || 8080;

app.use(cors());
app.use(express.json());

// Request logging middleware
app.use((req, res, next) => {
  console.log(`[API Service] ${req.method} ${req.url}`);
  next();
});

// Health check endpoint
app.get('/health', (req, res) => {
    res.status(200).json({ status: 'UP', service: 'order-api' });
});

// Order routes
app.use('/orders', orderRoutes);

// Error mapping
app.use((err, req, res, next) => {
    console.error(err.stack);
    res.status(500).send('Something broke!');
});

// Start server and initialize connections
if (process.env.NODE_ENV !== 'test') {
    connectRabbitMQ().then(() => {
        app.listen(PORT, () => {
            console.log(`API Service listening on port ${PORT}`);
        });
    });
}

module.exports = app;
