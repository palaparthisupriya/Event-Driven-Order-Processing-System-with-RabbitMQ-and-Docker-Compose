const request = require('supertest');
const app = require('../../src/app');
const pool = require('../../src/db');
const { publishOrderCreatedContent, connectRabbitMQ } = require('../../src/rabbitmq');

jest.mock('../../src/rabbitmq');
jest.mock('../../src/db', () => ({
    getConnection: jest.fn()
}));

describe('API Service Tests', () => {
    let mockConnection;

    beforeEach(() => {
        mockConnection = {
            beginTransaction: jest.fn(),
            execute: jest.fn(),
            commit: jest.fn(),
            rollback: jest.fn(),
            release: jest.fn()
        };
        pool.getConnection.mockResolvedValue(mockConnection);
        jest.clearAllMocks();
    });

    describe('GET /health', () => {
        it('should return 200 OK', async () => {
            const res = await request(app).get('/health');
            expect(res.statusCode).toEqual(200);
            expect(res.body.status).toEqual('UP');
        });
    });

    describe('POST /orders', () => {
        it('should create an order and return 201', async () => {
            const orderPayload = {
                productId: 'prod-123',
                quantity: 2,
                customerId: 'cust-abc'
            };

            const res = await request(app)
                .post('/orders')
                .send(orderPayload);

            expect(res.statusCode).toEqual(201);
            expect(res.body).toHaveProperty('orderId');
            expect(res.body.status).toEqual('PENDING');
            
            expect(mockConnection.execute).toHaveBeenCalledTimes(1);
            expect(publishOrderCreatedContent).toHaveBeenCalledTimes(1);
            expect(mockConnection.commit).toHaveBeenCalledTimes(1);
        });

        it('should return 400 for invalid payload', async () => {
            const invalidPayload = {
                productId: 'prod-123',
                // missing quantity
                customerId: 'cust-abc'
            };

            const res = await request(app)
                .post('/orders')
                .send(invalidPayload);

            expect(res.statusCode).toEqual(400);
            expect(res.body.errors).toBeDefined();
            expect(mockConnection.execute).not.toHaveBeenCalled();
            expect(publishOrderCreatedContent).not.toHaveBeenCalled();
        });

        it('should handle database error and rollback', async () => {
            mockConnection.execute.mockRejectedValue(new Error('DB Error'));

            const orderPayload = {
                productId: 'prod-123',
                quantity: 2,
                customerId: 'cust-abc'
            };

            const res = await request(app)
                .post('/orders')
                .send(orderPayload);

            expect(res.statusCode).toEqual(500);
            expect(mockConnection.rollback).toHaveBeenCalledTimes(1);
            expect(publishOrderCreatedContent).not.toHaveBeenCalled();
        });
    });
});
