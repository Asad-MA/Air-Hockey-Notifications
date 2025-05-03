import { client } from '../config/redis-connection.js';

class NotificationStreamService {
    async send(userId, type, message, extra = {}) {
        const streamKey = `notifications:${userId}`;
        const data = {
            type,
            message,
            ...extra,
            timestamp: Date.now().toString()
        };

        const messageId = await client.xAdd(streamKey, '*', data);
        console.log(`Stream notification sent to ${userId} with ID ${messageId}`);
        return messageId;
    }

    async read(userId, lastId = '$', count = 10, block = 5000) {
        const streamKey = `notifications:${userId}`;
        const result = await client.xRead(
            {
                key: streamKey,
                id: lastId
            },
            {
                COUNT: count,
                BLOCK: block // block 5s for new messages
            }
        );

        return result || [];
    }

    async trim(userId, maxLen = 1000) {
        const streamKey = `notifications:${userId}`;
        await client.xTrim(streamKey, {
            strategy: 'MAXLEN',
            strategyModifier: '~',
            threshold: maxLen
        });
    }

    async delete(userId, ids = []) {
        const streamKey = `notifications:${userId}`;
        if (ids.length > 0) {
            await client.xDel(streamKey, ids);
        }
    }
}

export const notificationStream = new NotificationStreamService();
