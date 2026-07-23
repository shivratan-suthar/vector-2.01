const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const { RtcTokenBuilder, RtcRole, RtmTokenBuilder, RtmRole } = require('agora-access-token');
const cors = require('cors');
require('dotenv').config();

const app = express();
app.use(cors());
app.use(express.json());
const server = http.createServer(app);

const io = new Server(server, {
    cors: { origin: '*', methods: ['GET', 'POST'] }
});

const PORT = process.env.PORT || 8080;
const APP_ID = process.env.APP_ID || "agoda_app_id";
const APP_CERTIFICATE = process.env.APP_CERTIFICATE || "agoda_app_certificate";

const activeStreams = new Set();      
const activeRooms = {}; // THE SERVER'S MEMORY BANK
const disconnectTimers = {};          
const inactivityTimers = {};          

const INACTIVITY_LIMIT = 10 * 60 * 1000; 
const TEACHER_GRACE_PERIOD = 2 * 60 * 1000; 

function cleanupRoom(roomId) {
    if (activeRooms[roomId]) delete activeRooms[roomId];
    if (activeStreams.has(roomId)) activeStreams.delete(roomId);
    
    if (inactivityTimers[roomId]) { clearTimeout(inactivityTimers[roomId]); delete inactivityTimers[roomId]; }
    if (disconnectTimers[roomId]) { clearTimeout(disconnectTimers[roomId]); delete disconnectTimers[roomId]; }
}

function resetInactivityTimer(roomId) {
    if (inactivityTimers[roomId]) clearTimeout(inactivityTimers[roomId]);
    inactivityTimers[roomId] = setTimeout(() => {
        console.log(`💤 Room ${roomId} inactive for 10 minutes. Terminating.`);
        io.to(roomId).emit('class-terminated', { message: 'Class closed automatically due to inactivity.' });
        cleanupRoom(roomId);
    }, INACTIVITY_LIMIT);
}

function broadcastStudentCount(roomId) {
    const room = activeRooms[roomId];
    if (!room) return;
    const studentCount = Object.values(room.users).filter(u => u.role === 'learner').length;
    io.to(roomId).emit('student-count-update', { count: studentCount });
}

setInterval(() => {
    for (const roomId in activeRooms) {
        const studentCount = Object.values(activeRooms[roomId].users).filter(u => u.role === 'learner').length;
        io.to(roomId).emit('server-ping', { status: 'active', studentCount, timestamp: Date.now() });
    }
}, 30000); 

app.get('/access-token', (req, res) => {
    const channelName = req.query.channel;
    const roleParam = req.query.role; 
    const userName = req.query.user;

    if (!channelName || !userName) return res.status(400).json({ error: 'Missing params' });
    if (roleParam === 'host' && activeStreams.has(channelName)) return res.status(409).json({ error: `Already live.` });

    const rtcRole = roleParam === 'host' ? RtcRole.PUBLISHER : RtcRole.SUBSCRIBER;
    const privilegeExpiredTs = Math.floor(Date.now() / 1000) + 7200;

    try {
        const rtcToken = RtcTokenBuilder.buildTokenWithUid(APP_ID, APP_CERTIFICATE, channelName, 0, rtcRole, privilegeExpiredTs);
        const rtmToken = RtmTokenBuilder.buildToken(APP_ID, APP_CERTIFICATE, userName, RtmRole.Rtm_User, privilegeExpiredTs);
        if (roleParam === 'host') activeStreams.add(channelName);
        return res.json({ rtcToken, rtmToken });
    } catch (error) { return res.status(500).json({ error: 'Failed' }); }
});

app.get('/streams', (req, res) => res.json({ streams: Array.from(activeStreams) }));
app.post('/end-stream', (req, res) => { cleanupRoom(req.body.channel); res.json({ success: true }); });

// =====================================================================
// SOCKET.IO EVENTS (The Smart Cache System)
// =====================================================================
io.on('connection', (socket) => {
    
    socket.on('join-room', (data) => {
        const roomId = data.room_id;
        const userType = data.role || 'learner';
        
        socket.join(roomId);
        
        // 1. Initialize Room Memory if it doesn't exist
        if (!activeRooms[roomId]) {
            activeRooms[roomId] = {
                users: {}, educatorUid: null,
                deckState: null, canvasState: '[]',
                activePoll: null, pollVotes: [],
                chatHistory: [], // Memorize chat
                studentStats: {} // Track overall top 10 performance
            };
        }
        
        const room = activeRooms[roomId];
        room.users[socket.id] = { role: userType };

        if (userType === 'educator' && disconnectTimers[roomId]) {
            clearTimeout(disconnectTimers[roomId]); delete disconnectTimers[roomId];
        }

        console.log(`✅ User ${socket.id} (${userType}) joined ${roomId}`);
        socket.to(roomId).emit('user-joined', { sid: socket.id, role: userType });
        broadcastStudentCount(roomId);
        resetInactivityTimer(roomId);

        // 2. INSTANT CATCH-UP FOR RECONNECTING LEARNERS
        if (userType === 'learner') {
            if (room.educatorUid) socket.emit('board-action', { action: 'EDUCATOR_INFO', uid: room.educatorUid });
            if (room.deckState) socket.emit('sync-deck-state', room.deckState);
            if (room.canvasState !== '[]') socket.emit('board-action', { type: 'canvas-update', state: room.canvasState });
            
            if (room.chatHistory.length > 0) socket.emit('chat-history', room.chatHistory);
            
            // Sync active poll and accurately adjust the timer for the late student
            if (room.activePoll) {
                const elapsedSeconds = Math.floor((Date.now() - room.activePoll.timestamp) / 1000);
                const remaining = room.activePoll.duration - elapsedSeconds;
                if (remaining > 0) {
                    socket.emit('board-action', { ...room.activePoll, duration: remaining });
                    room.pollVotes.forEach(v => socket.emit('board-action', v));
                }
            }
        }
    });

    socket.on('board-action', (roomId, actionData) => {
        resetInactivityTimer(roomId); 
        const room = activeRooms[roomId];
        
        if (room && actionData) {
            // Update the Server's Memory Bank based on the action
            if (actionData.action === 'EDUCATOR_INFO') room.educatorUid = actionData.uid;
            else if (actionData.type === 'canvas-update') room.canvasState = actionData.state;
            else if (actionData.action === 'POLL_START') { 
                room.activePoll = actionData; 
                room.pollVotes = []; 
            }
            else if (actionData.action === 'POLL_VOTE') {
                room.pollVotes.push(actionData);
                
                // Track Overall Student Stats
                if (actionData.studentName) {
                    if (!room.studentStats[actionData.studentName]) {
                        room.studentStats[actionData.studentName] = { name: actionData.studentName, correctCount: 0, cumulativeTime: 0 };
                    }
                    if (actionData.isCorrect) {
                        room.studentStats[actionData.studentName].correctCount += 1;
                        room.studentStats[actionData.studentName].cumulativeTime += (actionData.timeTaken || 0);
                    }
                }

                // Calculate Top 10 for CURRENT active poll (Fastest correct answers)
                const currentLeaderboard = room.pollVotes
                    .filter(v => v.isCorrect)
                    .sort((a, b) => (a.timeTaken || 0) - (b.timeTaken || 0))
                    .slice(0, 10)
                    .map(v => ({ name: v.studentName, timeTaken: v.timeTaken }));
                
                // Piggyback current poll leaderboard onto the vote broadcast
                actionData.currentLeaderboard = currentLeaderboard;
            }
            else if (actionData.action === 'POLL_CLOSED') {
                room.activePoll = null;
                
                // Calculate ABSOLUTE Top 10 Overall Ranking
                const overallLeaderboard = Object.values(room.studentStats)
                    .sort((a, b) => {
                        if (b.correctCount !== a.correctCount) {
                            return b.correctCount - a.correctCount; // Descending by correct answers
                        }
                        return a.cumulativeTime - b.cumulativeTime; // Ascending by shortest total time
                    })
                    .slice(0, 10);
                
                // Piggyback overall leaderboard onto the close broadcast
                actionData.overallLeaderboard = overallLeaderboard;
            }
            else if (actionData.action === 'POLL_UPDATE' && room.activePoll) {
                room.activePoll.duration += actionData.addTime;
            }
        }
        
        socket.to(roomId).emit('board-action', actionData);
        
        // Echo the final calculated leaderboard back to the Teacher who ended the poll
        if (actionData && actionData.action === 'POLL_CLOSED') {
            socket.emit('board-action', actionData); 
        }
    });

    socket.on('sync-deck-state', (roomId, deckData) => {
        resetInactivityTimer(roomId);
        if (activeRooms[roomId]) activeRooms[roomId].deckState = deckData;
        socket.to(roomId).emit('sync-deck-state', deckData);
    });

    socket.on('chat-message', (roomId, messageData) => {
        resetInactivityTimer(roomId); 
        if (!messageData.timestamp) messageData.timestamp = new Date().toISOString();
        
        const room = activeRooms[roomId];
        if (room) {
            room.chatHistory.push(messageData);
            if (room.chatHistory.length > 100) room.chatHistory.shift(); // Max 100 messages to prevent memory leaks
        }
        
        socket.to(roomId).emit('chat-message', messageData);
    });

    socket.on('disconnect', () => {
        for (const roomId in activeRooms) {
            const room = activeRooms[roomId];
            if (room && room.users[socket.id]) {
                const userType = room.users[socket.id].role;
                delete room.users[socket.id];
                
                broadcastStudentCount(roomId);
                
                if (Object.keys(room.users).length === 0) {
                    cleanupRoom(roomId);
                    break;
                }
                
                if (userType === 'educator') {
                    disconnectTimers[roomId] = setTimeout(() => {
                        io.to(roomId).emit('class-terminated', { message: 'Class ended. Educator lost connection.' });
                        cleanupRoom(roomId);
                    }, TEACHER_GRACE_PERIOD);
                }
                break;
            }
        }
    });
});

server.listen(PORT, () => console.log(`🚀 Smart Server running on port ${PORT}`));