import { createServer } from 'http';
import WebSocket, { WebSocketServer } from 'ws';
import {redisClient, connectRedis } from './config/redis-connection.js';
import {notificationService} from './services/NotificationSubService.js';

// WebSocket server setup
const wss = new WebSocketServer({ port: 3005 });
const clients = new Map(); // userId -> ws

await connectRedis();

// Handle WebSocket connections
wss.on('connection', async (ws) => {
    let userId = null;

    ws.on('message', async (msg) => {
        try {
            const parsed = JSON.parse(msg);

            if (parsed.type === 'register' && parsed.userId) {
                userId = parsed.userId;
                clients.set(userId, ws);
                console.log(`User ${userId} connected`);

                // Deliver offline notifications
                const missed = await notificationService.fetchOffline(userId);
                for (const notification of missed) {
                    if (ws.readyState === ws.OPEN) {
                        ws.send(JSON.stringify(notification));
                    }
                }
                if (missed.length) {
                    console.log(`Delivered ${missed.length} missed notifications to ${userId}`);
                }
            }
        } catch (err) {
            console.error('Failed to parse message:', err);
        }
    });

    ws.on('close', () => {
        if (userId) {
            clients.delete(userId);
            console.log(`User ${userId} disconnected`);
        }
    });
});

// Redis Pub/Sub: subscribe to all user notification channels
const subscriber = redisClient.duplicate();
await subscriber.connect();

await subscriber.pSubscribe('notifications:*', async (message, channel) => {
    const userId = channel.split(':')[1];
    const ws = clients.get(userId);

    if (ws && ws.readyState === ws.OPEN) {
        ws.send(message);
        console.log(`Delivered real-time notification to ${userId}`);
    } else {
        await notificationService.storeOffline(userId, JSON.parse(message));
        console.log(`Stored offline notification for ${userId}`);
    }
});

console.log('🔔 Notification WebSocket server running on ws://localhost:3005');