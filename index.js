import { createServer } from 'http';
import WebSocket, { WebSocketServer } from 'ws';
import { redisClient, connectRedis } from './config/redis-connection.js';
import { notificationService } from './services/NotificationSubService.js';
import { verifyToken } from './middleware/verify-token.js';
import cookie from 'cookie';
import Database from './config/db.js';

import Friend from './models/friends.js'; // Assuming you have a Friend model for friendships
import User from './models/User.js'; // Assuming you have a User model for user data

await connectRedis();

const server = createServer();
const wss = new WebSocketServer({ server });

const clients = new Map(); // Map<userId, ws>

// Redis Pub/Sub
const subscriber = redisClient.duplicate();
await subscriber.connect();
await subscriber.pSubscribe('notifications:*', async (message, channel) => {
    const userId = channel.split(':')[1];
    const ws = clients.get(userId);
    if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(message);
        console.log(`Delivered real-time notification to ${userId}`);
    } else {
        await notificationService.storeOffline(userId, JSON.parse(message));
        console.log(`Stored offline notification for ${userId}`);
    }
});

// Handle new connection
wss.on('connection', async (ws, req) => {
    const { pathname } = new URL(req.url, `http://${req.headers.host}`);
    let userId = null;
    let userEmail = null;

    try {
        const cookies = cookie.parse(req.headers.cookie || '');
        const token = cookies.token;
        if (!token) return ws.close(4000, 'Missing auth token');

        const decoded = await verifyToken(token);
        // console.log(`Decoded token: ${JSON.stringify(decoded)}`);
        userId = decoded.userId; // Assuming userId is in the token payload
        userEmail = decoded.email;
        if (!userEmail) return ws.close(4001, 'Invalid user');

        console.log(`Connected to ${pathname}: ${userEmail} : ${userId}`);

        if (pathname === '/notifications') {
            clients.set(userEmail, ws);

            const missed = await notificationService.fetchOffline(userEmail);
            for (const notification of missed) {
                if (ws.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify(notification));
                }
            }
            if (missed.length) {
                console.log(`Delivered ${missed.length} missed notifications to ${userEmail}`);
            }

            ws.on('close', () => {
                clients.delete(userEmail);
                console.log(`User ${userEmail} disconnected from notifications`);
            });

        } else if (pathname === '/status') {
            clients.set(userId, ws);
            const redisKey = `user:online:${userId}`;
            await redisClient.set(redisKey, '1', 'EX', 60);

            // Get friends
            const friendships = await Friend.find({
                $or: [{ requester: userId }, { recipent: userId }],
                status: 'active'
            });

            console.log(friendships)

            const friendIds = friendships.map(f =>
                f.requester.toString() === userId ? f.recipent.toString() : f.requester.toString()
            );

            // PART 1: Send current online friends to this user
            const pipeline = redisClient.multi();
            friendIds.forEach(fid => pipeline.exists(`user:online:${fid}`));
            const redisResults = await pipeline.exec();

            const onlineFriendIds = friendIds.filter((fid, i) => redisResults[i] == 1);
            console.log(`Online friends for ${userId}: ${JSON.stringify(onlineFriendIds)}`);
            let initialOnlineFriends = []
            // onlineFriendIds.forEach(async fid => {
                 initialOnlineFriends = await User.find({ _id: { $in: onlineFriendIds } }).select('displayName avatar email');
                 ws.send(JSON.stringify({
                type: 'initialOnlineFriends',
                onlineFriends: initialOnlineFriends
            }));
            // })

            

            // PART 2: Notify all online friends that this user is online
            const friendUsers = await User.find({ _id: { $in: friendIds } })
                .select('displayName avatar');

            const notifyPipeline = redisClient.multi();
            friendIds.forEach(fid => notifyPipeline.exists(`user:online:${fid}`));
            const notifyResults = await notifyPipeline.exec();

            console.log(`notifyResults: ${JSON.stringify(notifyResults)}`);
            console.log(`friendIds: ${JSON.stringify(friendIds)}`);

            friendIds.forEach(async (fid, i) => {
                if (notifyResults[i] == 1 && clients.has(fid)) {
                    const friendSocket = clients.get(fid);
                    const onlineFriends = await User.find({ _id: { $in: userId } }).select('displayName avatar email');
                    
                    friendSocket.send(JSON.stringify({
                        type: 'friendOnline',
                        onlineFriends,
                    }));
                }
            });


            const interval = setInterval(() => {
                redisClient.expire(redisKey, 60);
            }, 30000);

            ws.on('close', async () => {
                clearInterval(interval);
                redisClient.del(redisKey);

                // Get friends
            const friendships = await Friend.find({
                $or: [{ requester: userId }, { recipent: userId }],
                status: 'active'
            });

            console.log(friendships)

            const friendIds = friendships.map(f =>
                f.requester.toString() === userId ? f.recipent.toString() : f.requester.toString()
            );

                friendIds.forEach(async (fid, i) => {
                if (clients.has(fid)) {
                    const friendSocket = clients.get(fid);
                    const offlineFriends = await User.find({ _id: { $in: userId } }).select('displayName avatar email');
                    
                    friendSocket.send(JSON.stringify({
                        type: 'friendOffline',
                        offlineFriends,
                    }));
                }
            });

                console.log(`User ${userId} went offline`);
            });

        } else {
            ws.close(4002, 'Unsupported path');
        }
    } catch (err) {
        console.error('WS Auth Error:', err.message);
        ws.close(4001, 'Unauthorized');
    }
});

// Start server
const PORT = Number(process.env.NOTIFICATIONS_PORT) || 3005;
server.listen(PORT, () => {
    console.log('🧩 WebSocket server (notifications + status) running at ws://localhost:3005');
});
