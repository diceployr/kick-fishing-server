require('dotenv').config();
const express = require('express');
const http = require('http');
const fs = require('fs');
const path = require('path');
const cors = require('cors');
const { Pool } = require('pg');
const { Server } = require('socket.io');

const PORT = Number(process.env.PORT || 3000);
const DATABASE_URL = process.env.DATABASE_URL;
const STREAMS = (process.env.STREAM_IDS || 'stream-one,stream-two').split(',').map(s => s.trim()).filter(Boolean).slice(0, 2);
const MAX_ACTIVE = 15;
const AFK_MS = 3 * 60 * 1000;
const pool = DATABASE_URL ? new Pool({ connectionString: DATABASE_URL, ssl: process.env.PGSSLMODE === 'require' ? { rejectUnauthorized: false } : undefined, max: 5, idleTimeoutMillis: 30000, connectionTimeoutMillis: 10000 }) : null;
let databaseReady = false;
let databaseInitError = null;
async function initializeDatabase() {
  if (!pool) return;
  const schema = fs.readFileSync(path.join(__dirname, 'schema.sql'), 'utf8');
  await pool.query(schema);
  databaseReady = true;
  console.log('PostgreSQL schema initialized');
}
const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: process.env.OVERLAY_ORIGIN || '*', methods: ['GET', 'POST'] } });
const sessions = new Map(STREAMS.map(id => [id, { active: new Map(), queue: [] }]));

app.use(cors());
app.use(express.json({ limit: '32kb' }));
app.get('/', (_req, res) => res.json({ name: 'Kick Fishing Game Server', status: 'running', streams: STREAMS.length, maxPlayersPerStream: MAX_ACTIVE, note: 'Starter backend; Kick authentication and gameplay integration are not configured yet.' }));
app.get('/health', async (_req, res) => {
  let database = 'not configured';
  if (pool) { try { await pool.query('SELECT 1'); database = databaseReady ? 'connected' : 'connected_schema_pending'; } catch { database = 'error'; } }
  res.status(database === 'error' ? 503 : 200).json({ ok: database !== 'error', database, schemaReady: databaseReady, uptimeSeconds: Math.floor(process.uptime()), ...(databaseInitError ? { databaseInitError } : {}) });
});
app.get('/api/streams', (_req, res) => res.json(STREAMS.map(id => { const s = sessions.get(id); return { streamId: id, active: s.active.size, queued: s.queue.length, capacity: MAX_ACTIVE }; })));

async function touchPlayer(kickId, displayName) {
  if (!pool) return;
  await pool.query(`INSERT INTO players (kick_user_id, display_name, last_seen) VALUES ($1,$2,NOW()) ON CONFLICT (kick_user_id) DO UPDATE SET display_name=EXCLUDED.display_name,last_seen=NOW()`, [kickId, displayName || 'Angler']);
}
function snapshot(streamId) {
  const s = sessions.get(streamId);
  return { streamId, active: [...s.active.values()].map(p => ({ kickUserId: p.kickUserId, displayName: p.displayName })), queue: s.queue.map((p, i) => ({ kickUserId: p.kickUserId, displayName: p.displayName, position: i + 1 })), capacity: MAX_ACTIVE };
}
function broadcast(streamId) { io.to(`stream:${streamId}`).emit('lake:update', snapshot(streamId)); }
function promote(streamId) {
  const s = sessions.get(streamId);
  while (s.active.size < MAX_ACTIVE && s.queue.length) {
    const next = s.queue.shift();
    if (next) { next.lastActivity = Date.now(); s.active.set(next.kickUserId, next); io.to(`stream:${streamId}`).emit('queue:admitted', { displayName: next.displayName }); }
  }
  broadcast(streamId);
}
function joinQueue(streamId, player) {
  const s = sessions.get(streamId);
  if (!s) throw new Error('Unknown stream');
  if (s.active.has(player.kickUserId)) return { status: 'active', position: 0 };
  const existing = s.queue.find(p => p.kickUserId === player.kickUserId);
  if (existing) return { status: 'queued', position: s.queue.indexOf(existing) + 1 };
  if (s.active.size < MAX_ACTIVE) { player.lastActivity = Date.now(); s.active.set(player.kickUserId, player); broadcast(streamId); return { status: 'active', position: 0 }; }
  s.queue.push(player); broadcast(streamId); return { status: 'queued', position: s.queue.length };
}

// Temporary development endpoint. Replace with verified Kick OAuth/chat identity before going live.
app.post('/api/dev/queue', async (req, res) => {
  try {
    if (process.env.ENABLE_DEV_ENDPOINTS !== 'true') return res.status(403).json({ error: 'Development endpoint disabled' });
    const { streamId, kickUserId, displayName } = req.body || {};
    if (!sessions.has(streamId) || !kickUserId || String(kickUserId).length > 100) return res.status(400).json({ error: 'Valid streamId and kickUserId required' });
    const player = { kickUserId: String(kickUserId), displayName: String(displayName || 'Angler').slice(0, 40), lastActivity: Date.now() };
    await touchPlayer(player.kickUserId, player.displayName);
    res.json(joinQueue(streamId, player));
  } catch (e) { res.status(400).json({ error: e.message }); }
});
app.post('/api/dev/activity', (req, res) => {
  if (process.env.ENABLE_DEV_ENDPOINTS !== 'true') return res.status(403).json({ error: 'Development endpoint disabled' });
  const { streamId, kickUserId } = req.body || {}; const s = sessions.get(streamId); const p = s?.active.get(String(kickUserId));
  if (!p) return res.status(404).json({ error: 'Player is not active in this stream' });
  p.lastActivity = Date.now(); res.json({ ok: true });
});
app.post('/api/dev/leave-queue', (req, res) => {
  if (process.env.ENABLE_DEV_ENDPOINTS !== 'true') return res.status(403).json({ error: 'Development endpoint disabled' });
  const { streamId, kickUserId } = req.body || {}; const s = sessions.get(streamId);
  if (!s) return res.status(404).json({ error: 'Unknown stream' });
  s.queue = s.queue.filter(p => p.kickUserId !== String(kickUserId)); broadcast(streamId); res.json({ ok: true });
});

io.on('connection', socket => {
  socket.on('overlay:join', ({ streamId } = {}) => {
    if (!sessions.has(streamId)) return socket.emit('error:message', 'Unknown stream');
    socket.join(`stream:${streamId}`); socket.emit('lake:update', snapshot(streamId));
  });
});

setInterval(() => {
  for (const [streamId, s] of sessions) {
    let changed = false; const now = Date.now();
    for (const [id, p] of s.active) if (now - p.lastActivity >= AFK_MS) { s.active.delete(id); changed = true; io.to(`stream:${streamId}`).emit('player:afk', { displayName: p.displayName }); }
    if (changed) promote(streamId);
  }
}, 5000).unref();

async function start() {
  if (pool) {
    try { await initializeDatabase(); }
    catch (error) { databaseInitError = error.message; console.error('Database schema initialization failed:', error); }
  }
  server.listen(PORT, () => console.log(`Fishing server listening on ${PORT}; streams=${STREAMS.join(',')}`));
}
start();
