/**
 * SecureChat Ultra Pro - Real-Time E2EE Chat, Voice Note, Media & WebRTC Server
 * Dual-Transport (Socket.IO + HTTP REST Sync) + PostgreSQL / Memory Store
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
const seenMsgIds = new Set();

function normalizeRoom(roomId) {
  return String(roomId || '').trim().toUpperCase();
}

async function saveAndBroadcastMessage(rawData) {
  const { msgId, roomId, sender, ciphertext, nonce, created_at } = rawData || {};
  const cleanRoom = normalizeRoom(roomId);
  if (!cleanRoom || !sender || !ciphertext) return null;

  const id = String(msgId || (Date.now() + '-' + Math.random().toString(36).substring(2, 8)));
  const msgPayload = {
    msgId: id,
    roomId: cleanRoom,
    sender: String(sender),
    ciphertext: String(ciphertext),
    nonce: String(nonce || '0'),
    created_at: created_at || new Date().toISOString()
  };

  const isDuplicate = seenMsgIds.has(id);
  seenMsgIds.add(id);
  if (seenMsgIds.size > 5000) {
    const first = seenMsgIds.values().next().value;
    seenMsgIds.delete(first);
  }

  if (!isDuplicate) {
    try {
      if (pool) {
        await pool.query(
          'INSERT INTO encrypted_messages (room_id, sender, ciphertext, nonce, created_at) VALUES ($1, $2, $3, $4, $5)',
          [cleanRoom, msgPayload.sender, msgPayload.ciphertext, msgPayload.nonce, msgPayload.created_at]
        );
      }
    } catch (err) {
      console.error('DB insert warning:', err.message);
    }

    if (!memoryMessages[cleanRoom]) memoryMessages[cleanRoom] = [];
    memoryMessages[cleanRoom].push(msgPayload);
    if (memoryMessages[cleanRoom].length > 150) {
      memoryMessages[cleanRoom].shift();
    }

    io.to(cleanRoom).emit('receive_message', msgPayload);
  }

  return msgPayload;
}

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

// HTTP REST endpoint for reliable message/voice/media delivery
app.post('/api/messages', async (req, res) => {
  try {
    const saved = await saveAndBroadcastMessage(req.body);
    if (!saved) return res.status(400).json({ error: 'Invalid payload' });
    res.json({ ok: true, msgId: saved.msgId });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// HTTP REST endpoint to fetch messages for room sync
app.get('/api/messages/:roomId', async (req, res) => {
  const cleanRoom = normalizeRoom(req.params.roomId);
  try {
    if (pool) {
      const result = await pool.query(
        'SELECT sender, ciphertext, nonce, created_at FROM encrypted_messages WHERE room_id = $1 ORDER BY id ASC LIMIT 100',
        [cleanRoom]
      );
      return res.json(result.rows);
    }
    return res.json(memoryMessages[cleanRoom] || []);
  } catch (err) {
    return res.json(memoryMessages[cleanRoom] || []);
  }
});

io.on('connection', (socket) => {
  console.log(`🔌 Connected: ${socket.id}`);

  socket.on('join_room', async ({ roomId, username }) => {
    const cleanRoom = normalizeRoom(roomId);
    if (!cleanRoom) return;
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
      socket.emit('load_history', memoryMessages[cleanRoom] || []);
    }
  });

  socket.on('send_message', async (data) => {
    await saveAndBroadcastMessage(data);
  });

  socket.on('typing', ({ roomId, username }) => {
    const cleanRoom = normalizeRoom(roomId);
    if (cleanRoom) socket.to(cleanRoom).emit('user_typing', { username });
  });

  // WebRTC Audio & Video Call Signaling
  socket.on('call_offer', (data) => {
    const cleanRoom = normalizeRoom(data && data.roomId);
    if (cleanRoom) socket.to(cleanRoom).emit('call_offer', data);
  });

  socket.on('call_answer', (data) => {
    const cleanRoom = normalizeRoom(data && data.roomId);
    if (cleanRoom) socket.to(cleanRoom).emit('call_answer', data);
  });

  socket.on('ice_candidate', (data) => {
    const cleanRoom = normalizeRoom(data && data.roomId);
    if (cleanRoom) socket.to(cleanRoom).emit('ice_candidate', data);
  });

  socket.on('call_ended', (data) => {
    const cleanRoom = normalizeRoom(data && data.roomId);
    if (cleanRoom) socket.to(cleanRoom).emit('call_ended');
  });

  socket.on('disconnect', () => {
    console.log(`❌ Disconnected: ${socket.id}`);
  });
});


// ================= BUILT-IN SELF KEEP-ALIVE (PREVENT RENDER SLEEP) =================
const SELF_PING_INTERVAL_MS = 10 * 60 * 1000; // Every 10 minutes
function getPublicAppUrl() {
  if (process.env.RENDER_EXTERNAL_URL) {
    return process.env.RENDER_EXTERNAL_URL.replace(/\/+$/, '');
  }
  if (process.env.APP_URL) {
    return process.env.APP_URL.replace(/\/+$/, '');
  }
  return `http://127.0.0.1:${process.env.PORT || 3000}`;
}

function startKeepAliveScheduler() {
  const targetUrl = `${getPublicAppUrl()}/api/health`;
  const client = targetUrl.startsWith('https://') ? require('https') : require('http');

  setInterval(() => {
    try {
      const req = client.get(targetUrl, (res) => {
        res.resume();
        console.log(`💓 Keep-alive ping -> ${targetUrl} (Status: ${res.statusCode})`);
      });
      req.on('error', (err) => {
        console.log('💓 Keep-alive local tick:', err.message);
      });
      req.setTimeout(15000, () => req.destroy());
    } catch (e) {
      console.log('💓 Keep-alive error:', e.message);
    }
  }, SELF_PING_INTERVAL_MS);
}

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`🚀 SecureChat Ultra Pro running on port ${PORT} | Made by Suraj`);
  startKeepAliveScheduler();
});
