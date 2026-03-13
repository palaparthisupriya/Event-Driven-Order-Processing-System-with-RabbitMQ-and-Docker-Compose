const { processOrder } = require('../../src/consumer');
const pool = require('../../src/db');

jest.mock('../../src/db', () => ({
    getConnection: jest.fn()
}));

describe('Consumer Service Tests', () => {
    let mockConnection;

    beforeEach(() => {
        mockConnection = {
            execute: jest.fn(),
            release: jest.fn()
        };
        pool.getConnection.mockResolvedValue(mockConnection);
        jest.clearAllMocks();
    });

    describe('processOrder', () => {
        it('should update order status to PROCESSED successfully', async () => {
            const eventPayload = {
                orderId: 'uuid-123',
                productId: 'prod-123',
                quantity: 1,
                customerId: 'cust-123'
            };

            // Mock finding the pending order
            mockConnection.execute.mockResolvedValueOnce([[{ status: 'PENDING' }]]);
            
            await processOrder(eventPayload);

            expect(mockConnection.execute).toHaveBeenCalledWith(
                'UPDATE orders SET status = ? WHERE order_id = ?',
                ['PROCESSED', 'uuid-123']
            );
        });

        it('should be idempotent and skip if already PROCESSED', async () => {
            const eventPayload = {
                orderId: 'uuid-123'
            };

            // Mock finding an already processed order
            mockConnection.execute.mockResolvedValueOnce([[{ status: 'PROCESSED' }]]);
            
            await processOrder(eventPayload);

            // Expect update NOT to have been called
            expect(mockConnection.execute).toHaveBeenCalledTimes(1); // Only the SELECT was called
        });

        it('should throw an error if order is not found', async () => {
             const eventPayload = {
                orderId: 'uuid-404'
            };

            mockConnection.execute.mockResolvedValueOnce([[]]);

            await expect(processOrder(eventPayload)).rejects.toThrow('Order uuid-404 not found');
        });
    });
});
