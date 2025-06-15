import { createServer } from 'http';
import WebSocket, { WebSocketServer } from 'ws';
import {redisClient, connectRedis } from './config/redis-connection.js';
import {notificationService} from './services/NotificationSubService.js';

import { verifyToken } from './middleware/verify-token.js';
import cookie from 'cookie';
import Database from './config/db.js';


// WebSocket server setup
const wss = new WebSocketServer({ port: 3005 });
const clients = new Map(); // userId -> ws

await connectRedis();

// Handle WebSocket connections
wss.on('connection', async (ws , req) => {
    let userId = null;

    // console.log(req.headers.cookie);

    try {
        const cookies = cookie.parse(req.headers.cookie || '');
        const token = cookies.token;
    
        if (!token) {
          ws.close(4000, 'Missing auth token');
          return;
        }
    
        const decoded = await verifyToken(token) // 🔐 Use your actual secret here
        // console.log(decoded);
        userId = decoded.email; // Or .userId if that’s in your payload
        clients.set(userId, ws);
        console.log(`Authenticated: ${userId}`);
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
      } catch (err) {
        console.error('Authentication failed:', err.message);
        ws.close(4001, 'Invalid token');
      }


    ws.on('message', async (msg) => {
      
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