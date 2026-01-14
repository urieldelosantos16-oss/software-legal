import express from 'express';
import { createServer } from 'http';
import { Server } from 'socket.io';
import cors from 'cors';

const app = express();
app.use(cors());

const httpServer = createServer(app);
const io = new Server(httpServer, {
    cors: {
        origin: "*",
        methods: ["GET", "POST"]
    },
    maxHttpBufferSize: 1e7 // 10MB chunk limit for Socket.io
});

const PORT = process.env.PORT || 3001;
const MAX_FILE_SIZE = 50 * 1024 * 1024; // 50MB
const MAX_FILES_PER_SESSION = 20;

// Store active desktop connections: lawyerId -> socketId
const lawyerRegistry = new Map();

io.on('connection', (socket) => {
    console.log('User connected:', socket.id);
    let sessionFileCount = 0;

    // 1. REGISTRATION (For Desktop Agents)
    socket.on('register-desktop', ({ lawyerId, deviceId }) => {
        console.log(`Desktop Registered: Lawyer ${lawyerId} on Device ${deviceId}`);
        lawyerRegistry.set(lawyerId, socket.id);
        socket.isDesktop = true;
        socket.lawyerId = lawyerId;

        // Broadcast presence update if needed (or handle via check-status)
        io.emit('lawyer-presence-update', { lawyerId, status: 'online' });
    });

    // 2. CHAT SIGNALING (Pure Stateless Relay)
    // Client sends to Lawyer Host
    socket.on('chat-to-host', ({ lawyerId, message, senderName }) => {
        const desktopSocketId = lawyerRegistry.get(lawyerId);
        if (desktopSocketId) {
            io.to(desktopSocketId).emit('chat-incoming', {
                message,
                senderId: socket.id,
                senderName,
                timestamp: new Date()
            });
        } else {
            socket.emit('chat-error', { error: 'Lawyer is offline' });
        }
    });

    // Lawyer Host sends to Client (Directly to the client who initiated)
    socket.on('chat-to-client', ({ clientId, message, senderName }) => {
        io.to(clientId).emit('chat-message', {
            senderName,
            message,
            timestamp: new Date()
        });
    });

    // PRESENCE CHECK
    socket.on('check-lawyer-status', (lawyerId) => {
        const isOnline = lawyerRegistry.has(lawyerId);
        socket.emit('lawyer-status', { lawyerId, status: isOnline ? 'online' : 'offline' });
    });

    // 3. FILE RELAY (Robust Relay Model)
    // Step A: Init Transfer
    socket.on('file-init', ({ lawyerId, fileName, fileSize, activityId, caseId, transferId }) => {
        if (fileSize > MAX_FILE_SIZE) {
            return socket.emit('transfer-error', { transferId, error: 'File exceeds 50MB limit' });
        }
        if (sessionFileCount >= MAX_FILES_PER_SESSION) {
            return socket.emit('transfer-error', { transferId, error: 'Session file limit reached' });
        }

        const desktopSocketId = lawyerRegistry.get(lawyerId);
        if (!desktopSocketId) {
            return socket.emit('transfer-error', { transferId, error: 'Desktop agent is offline' });
        }

        sessionFileCount++;
        console.log(`Init Transfer: ${fileName} (${fileSize} bytes) to Lawyer ${lawyerId}`);

        // Forward init to desktop
        io.to(desktopSocketId).emit('file-incoming-init', {
            transferId,
            fileName,
            fileSize,
            activityId,
            caseId,
            senderId: socket.id
        });
    });

    // Step B: Chunk Relay
    socket.on('file-chunk', ({ transferId, targetLawyerId, chunk }) => {
        const desktopSocketId = lawyerRegistry.get(targetLawyerId);
        if (desktopSocketId) {
            // Direct relay of binary chunk
            io.to(desktopSocketId).emit('file-incoming-chunk', {
                transferId,
                chunk
            });
        }
    });

    // Step C: End Transfer
    socket.on('file-end', ({ transferId, targetLawyerId }) => {
        const desktopSocketId = lawyerRegistry.get(targetLawyerId);
        if (desktopSocketId) {
            io.to(desktopSocketId).emit('file-incoming-end', { transferId });
        }
    });

    // Step D: ACK from Desktop
    socket.on('file-saved-ack', ({ transferId, senderId, filePath }) => {
        io.to(senderId).emit('transfer-success', { transferId, filePath });
    });

    socket.on('disconnect', () => {
        console.log('User disconnected:', socket.id);
        if (socket.isDesktop && socket.lawyerId) {
            lawyerRegistry.delete(socket.lawyerId);
            io.emit('lawyer-presence-update', { lawyerId: socket.lawyerId, status: 'offline' });
        }
    });
});

httpServer.listen(PORT, () => {
    console.log(`Public Relay running on port ${PORT}`);
    console.log(`Security: Max File Size ${MAX_FILE_SIZE / (1024 * 1024)}MB`);
});
