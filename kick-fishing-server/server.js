require('dotenv').config();
const express = require('express');
const http = require('http');
const cors = require('cors');
const { Pool } = require('pg');
const { Server } = require('socket.io');

const PORT = Number(process.env.PORT || 3000);
const DATABASE_URL = process.env.DATABASE_URL;
const STREAMS = (process.env.STREAM_IDS || 'stream-one,stream-two').split(',').map(s => s.trim()).filter(Boolean).slice(0, 2);
const MAX_ACTIVE = 15;
const AFK_MS = 3 * 60 * 1000;
const DEV_ENABLED = process.env.ENABLE_DEV_ENDPOINTS === 'true';
const pool = DATABASE_URL ? new Pool({ connectionString: DATABASE_URL, ssl: process.env.PGSSLMODE === 'require' ? { rejectUnauthorized: false } : undefined }) : null;
const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: process.env.OVERLAY_ORIGIN || '*', methods: ['GET', 'POST'] } });
const sessions = new Map(STREAMS.map(id => [id, { active: new Map(), queue: [] }]));

app.use(cors());
app.use(express.json({ limit: '32kb' }));
app.get('/', (_req, res) => res.json({ name: 'Kick Fishing Game Server', status: 'running', streams: STREAMS.length, maxPlayersPerStream: MAX_ACTIVE, note: 'Account persistence foundation; verified Kick identity and live gameplay are not configured yet.' }));
app.get('/health', async (_req, res) => {
  let database = 'not configured';
  if (pool) { try { await pool.query('SELECT 1'); database = 'connected'; } catch { database = 'error'; } }
  res.json({ ok: true, database, uptimeSeconds: Math.floor(process.uptime()) });
});
app.get('/api/streams', (_req, res) => res.json(STREAMS.map(id => { const s = sessions.get(id); return { streamId: id, active: s.active.size, queued: s.queue.length, capacity: MAX_ACTIVE }; })));

async function touchPlayer(kickId, displayName) {
  if (!pool) throw new Error('Database is not configured');
  await pool.query(`INSERT INTO players (kick_user_id, display_name, last_seen) VALUES ($1,$2,NOW()) ON CONFLICT (kick_user_id) DO UPDATE SET display_name=EXCLUDED.display_name,last_seen=NOW()`, [kickId, displayName || 'Angler']);
}
async function getPlayer(kickId) {
  if (!pool) throw new Error('Database is not configured');
  const result = await pool.query(`SELECT kick_user_id, display_name, fishing_coins, xp, level, inventory, collection, owned_rods, owned_boats, equipped_rod, equipped_boat, first_dice_fish_at, last_seen, created_at FROM players WHERE kick_user_id=$1`, [kickId]);
  return result.rows[0] || null;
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
function devOnly(req, res, next) {
  if (!DEV_ENABLED) return res.status(403).json({ error: 'Development endpoints are disabled. Do not enable these on a public live deployment.' });
  next();
}
function validKickId(value) { return typeof value === 'string' && value.trim().length > 0 && value.length <= 100; }

// TEMPORARY TEST ROUTES ONLY. They accept caller-supplied Kick IDs and are not authentication.
app.post('/api/dev/queue', devOnly, async (req, res) => {
  try {
    const { streamId, kickUserId, displayName } = req.body || {};
    if (!sessions.has(streamId) || !validKickId(kickUserId)) return res.status(400).json({ error: 'Valid streamId and kickUserId required' });
    const player = { kickUserId: kickUserId.trim(), displayName: String(displayName || 'Angler').slice(0, 40), lastActivity: Date.now() };
    await touchPlayer(player.kickUserId, player.displayName);
    res.json(joinQueue(streamId, player));
  } catch (e) { res.status(400).json({ error: e.message }); }
});
app.post('/api/dev/activity', devOnly, (req, res) => {
  const { streamId, kickUserId } = req.body || {}; const s = sessions.get(streamId); const p = s?.active.get(String(kickUserId));
  if (!p) return res.status(404).json({ error: 'Player is not active in this stream' });
  p.lastActivity = Date.now(); res.json({ ok: true });
});
app.post('/api/dev/leave-queue', devOnly, (req, res) => {
  const { streamId, kickUserId } = req.body || {}; const s = sessions.get(streamId);
  if (!s) return res.status(404).json({ error: 'Unknown stream' });
  s.queue = s.queue.filter(p => p.kickUserId !== String(kickUserId)); broadcast(streamId); res.json({ ok: true });
});
app.get('/api/dev/player/:kickUserId', devOnly, async (req, res) => {
  try {
    if (!validKickId(req.params.kickUserId)) return res.status(400).json({ error: 'Valid Kick user ID required' });
    const player = await getPlayer(req.params.kickUserId);
    if (!player) return res.status(404).json({ error: 'Player account not found yet. Join a test queue first.' });
    res.json({ player });
  } catch (e) { res.status(500).json({ error: e.message }); }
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

server.listen(PORT, () => console.log(`Fishing server listening on ${PORT}; streams=${STREAMS.join(',')}`));
