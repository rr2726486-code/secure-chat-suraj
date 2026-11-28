/**
 * SecureChat Ultra Pro - Real-Time E2EE Chat, Voice Note, Media & WebRTC Server
 * Made by Suraj
 */
require('dotenv').config();
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');

const app = express();
app.use(cors());
app.use(express.json({ limit: '25mb' }));
app.use(express.static(__dirname));

const server = http.createServer(app);
const io = new Server(server, {
  maxHttpBufferSize: 25e6,
  pingTimeout: 60000,
  pingInterval: 25000,
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  }
});

let pool = null;
const memoryMessages = {};

if (process.env.DATABASE_URL) {
  const { Pool } = require('pg');
  pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: { rejectUnauthorized: false }
  });

  pool.query(`
    CREATE TABLE IF NOT EXISTS encrypted_messages (
      id SERIAL PRIMARY KEY,
      room_id VARCHAR(120) NOT NULL,
      sender VARCHAR(80) NOT NULL,
      ciphertext TEXT NOT NULL,
      nonce TEXT NOT NULL,
      created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    );
  `).then(() => {
    console.log('✅ PostgreSQL Connected & Ready');
  }).catch((err) => {
    console.error('⚠️ PostgreSQL Error (Using Memory Fallback):', err.message);
    pool = null;
  });
}

app.get('/api/health', (req, res) => {
  res.json({
    status: 'OK',
    app: 'SecureChat Ultra Pro',
    author: 'Made by Suraj'
  });
});

io.on('connection', (socket) => {
  console.log(`🔌 Connected: ${socket.id}`);

  socket.on('join_room', async ({ roomId, username }) => {
    if (!roomId) return;
    const cleanRoom = roomId.trim().toUpperCase();
    socket.join(cleanRoom);
    console.log(`👤 ${username} joined ${cleanRoom}`);

    try {
      if (pool) {
        const result = await pool.query(
          'SELECT sender, ciphertext, nonce, created_at FROM encrypted_messages WHERE room_id = $1 ORDER BY id ASC LIMIT 100',
          [cleanRoom]
        );
        socket.emit('load_history', result.rows);
      } else {
        socket.emit('load_history', memoryMessages[cleanRoom] || []);
      }
    } catch (err) {
      console.error('History load error:', err.message);
    }
  });

  socket.on('send_message', async (data) => {
    const { msgId, roomId, sender, ciphertext, nonce, created_at } = data;
    if (!roomId || !sender || !ciphertext || !nonce) return;

    const cleanRoom = roomId.trim().toUpperCase();
    const msgPayload = {
      msgId: msgId || Date.now().toString(),
      roomId: cleanRoom,
      sender,
      ciphertext,
      nonce,
      created_at: created_at || new Date().toISOString()
    };

    try {
      if (pool) {
        await pool.query(
          'INSERT INTO encrypted_messages (room_id, sender, ciphertext, nonce) VALUES ($1, $2, $3, $4)',
          [cleanRoom, sender, ciphertext, nonce]
        );
      } else {
        if (!memoryMessages[cleanRoom]) memoryMessages[cleanRoom] = [];
        memoryMessages[cleanRoom].push(msgPayload);
        if (memoryMessages[cleanRoom].length > 100) memoryMessages[cleanRoom].shift();
      }

      socket.to(cleanRoom).emit('receive_message', msgPayload);
    } catch (err) {
      console.error('Save error:', err.message);
    }
  });

  socket.on('typing', ({ roomId, username }) => {
    if (roomId) socket.to(roomId.trim().toUpperCase()).emit('user_typing', { username });
  });

  socket.on('call_offer', (data) => {
    if (data.roomId) socket.to(data.roomId.trim().toUpperCase()).emit('call_offer', data);
  });

  socket.on('call_answer', (data) => {
    if (data.roomId) socket.to(data.roomId.trim().toUpperCase()).emit('call_answer', data);
  });

  socket.on('ice_candidate', (data) => {
    if (data.roomId) socket.to(data.roomId.trim().toUpperCase()).emit('ice_candidate', data);
  });

  socket.on('call_ended', (data) => {
    if (data.roomId) socket.to(data.roomId.trim().toUpperCase()).emit('call_ended');
  });

  socket.on('disconnect', () => {
    console.log(`❌ Disconnected: ${socket.id}`);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`🚀 SecureChat Ultra Pro running on port ${PORT} | Made by Suraj`);
});
