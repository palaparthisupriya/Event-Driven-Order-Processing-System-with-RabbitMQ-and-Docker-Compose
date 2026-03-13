const express = require('express');
const { body, validationResult } = require('express-validator');
const { v4: uuidv4 } = require('uuid');
const pool = require('./db');
const { publishOrderCreatedContent } = require('./rabbitmq');

const router = express.Router();

router.post('/', 
    [
        body('productId').isString().notEmpty().withMessage('productId must be a non-empty string'),
        body('quantity').isInt({ gt: 0 }).withMessage('quantity must be an integer greater than 0'),
        body('customerId').isString().notEmpty().withMessage('customerId must be a non-empty string')
    ],
    async (req, res) => {
        const errors = validationResult(req);
        if (!errors.isEmpty()) {
            return res.status(400).json({ errors: errors.array() });
        }

        const { productId, quantity, customerId } = req.body;
        const orderId = uuidv4();
        const createdAt = new Date().toISOString().slice(0, 19).replace('T', ' '); // MySQL format

        let connection;
        try {
            connection = await pool.getConnection();
            await connection.beginTransaction();

            const query = `
                INSERT INTO orders (order_id, product_id, customer_id, quantity, status, created_at)
                VALUES (?, ?, ?, ?, 'PENDING', ?)
            `;
            
            await connection.execute(query, [orderId, productId, customerId, quantity, createdAt]);
            
            // Construct Event
            const orderEvent = {
                orderId,
                productId,
                quantity,
                customerId,
                timestamp: new Date().toISOString()
            };

            // Publish Event
            await publishOrderCreatedContent(orderEvent);

            await connection.commit();
            
            res.status(201).json({
                orderId,
                productId,
                quantity,
                customerId,
                status: 'PENDING',
                createdAt: new Date().toISOString()
            });

        } catch (error) {
            if (connection) {
                await connection.rollback();
            }
            console.error('Error processing order:', error);
            res.status(500).json({ error: 'Internal server error while processing order' });
        } finally {
            if (connection) {
                connection.release();
            }
        }
    }
);

module.exports = router;
