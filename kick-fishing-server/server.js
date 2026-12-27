require('dotenv').config();
const express = require('express');
const http = require('http');
const cors = require('cors');
const crypto = require('crypto');
const { Pool } = require('pg');
const { Server } = require('socket.io');

const PORT = Number(process.env.PORT || 3000);
const DATABASE_URL = process.env.DATABASE_URL;
const STREAMS = (process.env.STREAM_IDS || 'diceployr').split(',').map(s => s.trim()).filter(Boolean).slice(0, 2);
const MAX_ACTIVE = 15;
const AFK_MS = 3 * 60 * 1000;
const DEV_ENABLED = process.env.ENABLE_DEV_ENDPOINTS === 'true';
const KICK_AUTO_SUBSCRIBE = process.env.KICK_AUTO_SUBSCRIBE === 'true';
const KICK_CLIENT_ID = process.env.KICK_CLIENT_ID;
const KICK_CLIENT_SECRET = process.env.KICK_CLIENT_SECRET;
const KICK_REDIRECT_URI = process.env.KICK_REDIRECT_URI || 'https://kick-fishing-server-production.up.railway.app/auth/kick/callback';
const pool = DATABASE_URL ? new Pool({ connectionString: DATABASE_URL, ssl: process.env.PGSSLMODE === 'require' ? { rejectUnauthorized: false } : undefined }) : null;
const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: process.env.OVERLAY_ORIGIN || '*', methods: ['GET', 'POST'] } });
const sessions = new Map(STREAMS.map(id => [id, { active: new Map(), queue: [] }]));
const oauthStates = new Map();
const fishingStates = new Map();
const castCooldowns = new Map();
const ROD_TABLE = [
  { name: 'Basic Rod', price: 2600, bonus: 0 },
  { name: 'Wooden Rod', price: 5100, bonus: 1 },
  { name: 'Fiberglass Rod', price: 10300, bonus: 2 },
  { name: 'Bamboo Rod', price: 18800, bonus: 3 },
  { name: 'Steel Rod', price: 29900, bonus: 4 },
  { name: 'Carbon Rod', price: 42800, bonus: 5 },
  { name: 'Pro Angler Rod', price: 64100, bonus: 6 },
  { name: 'Graphite Rod', price: 94100, bonus: 7 },
  { name: 'Tournament Rod', price: 136800, bonus: 8 },
  { name: 'Titanium Rod', price: 192400, bonus: 9 },
  { name: 'Deepwater Rod', price: 256500, bonus: 10 },
  { name: 'Shadow Rod', price: 342000, bonus: 11 },
  { name: 'Storm Rod', price: 444600, bonus: 12 },
  { name: 'Phantom Rod', price: 555800, bonus: 13 },
  { name: 'Legend Rod', price: 705400, bonus: 14 },
  { name: 'Dragon Rod', price: 855000, bonus: 15 },
  { name: 'Titan Rod', price: 1068800, bonus: 16 },
  { name: 'Leviathan Rod', price: 1282500, bonus: 17 },
  { name: 'Mythical Rod', price: 1581800, bonus: 18 },
  { name: 'Godly Rod', price: 1923800, bonus: 20 }
];
const BOAT_TABLE = [
  // 10 Fishing Coin boats
  { name: 'Wooden Raft', price: 5000, currency: 'coins', bonus: 1 },
  { name: 'Fishing Canoe', price: 12000, currency: 'coins', bonus: 2 },
  { name: 'Small Jon Boat', price: 25000, currency: 'coins', bonus: 3 },
  { name: 'Aluminum Boat', price: 45000, currency: 'coins', bonus: 4 },
  { name: 'Bass Boat', price: 80000, currency: 'coins', bonus: 5 },
  { name: 'Fishing Skiff', price: 140000, currency: 'coins', bonus: 6 },
  { name: 'Deepwater Cruiser', price: 230000, currency: 'coins', bonus: 7 },
  { name: 'Tournament Vessel', price: 360000, currency: 'coins', bonus: 8 },
  { name: 'Luxury Fishing Yacht', price: 550000, currency: 'coins', bonus: 9 },
  { name: 'Legendary Fishing Yacht', price: 800000, currency: 'coins', bonus: 10 },

  // 5 Kick Channel Points boats
  { name: 'Golden Speedboat', price: 5000, currency: 'channel_points', bonus: 6 },
  { name: 'Phantom Cruiser', price: 10000, currency: 'channel_points', bonus: 7 },
  { name: 'Dragon Vessel', price: 15000, currency: 'channel_points', bonus: 8 },
  { name: 'Leviathan Yacht', price: 20000, currency: 'channel_points', bonus: 9 },
  { name: 'Godly Battleship', price: 25000, currency: 'channel_points', bonus: 10 }
];
const FISH_TABLE = [
  { name: 'Bluegill', coins: 8, xp: 5, weight: 30 },
  { name: 'Perch', coins: 12, xp: 7, weight: 24 },
  { name: 'Bass', coins: 18, xp: 10, weight: 18 },
  { name: 'Catfish', coins: 25, xp: 13, weight: 12 },
  { name: 'Trout', coins: 32, xp: 16, weight: 8 },
  { name: 'Walleye', coins: 45, xp: 20, weight: 5 },
  { name: 'Pike', coins: 60, xp: 25, weight: 2 },
  { name: 'Golden Koi', coins: 100, xp: 35, weight: 1 }
];

const LOCATIONS = [
  'Freshwater Lake',
  'Forest River',
  'Tropical Ocean',
  'Deepwater',
  'Frozen Lake',
  'Mystery Swamp',
  'Fantasy Waters',
  'Mountain Reservoir'
];

let currentLocation = 'Freshwater Lake';
let nextLocationChange = Date.now() + 30 * 60 * 1000;
let locationWarningSent = false;
const LOCATION_FISH_TABLE = {
  'Freshwater Lake': [
    { name: 'Bass', coins: 40, xp: 10, weight: 30 },
    { name: 'Perch', coins: 20, xp: 7, weight: 25 },
    { name: 'Catfish', coins: 65, xp: 13, weight: 15 },
    { name: 'Lake Trout', coins: 150, xp: 20, weight: 5 }
  ],
  'Forest River': [
    { name: 'Salmon', coins: 100, xp: 16, weight: 25 },
    { name: 'Pike', coins: 85, xp: 15, weight: 20 },
    { name: 'River Trout', coins: 75, xp: 13, weight: 20 },
    { name: 'Golden Salmon', coins: 600, xp: 35, weight: 2 }
  ],
  'Tropical Ocean': [
    { name: 'Tuna', coins: 175, xp: 20, weight: 25 },
    { name: 'Mahi-Mahi', coins: 225, xp: 22, weight: 20 },
    { name: 'Marlin', coins: 500, xp: 30, weight: 8 },
    { name: 'Bluefin Tuna', coins: 1000, xp: 40, weight: 2 }
  ],
  'Deepwater': [
    { name: 'Swordfish', coins: 450, xp: 30, weight: 15 },
    { name: 'Shark', coins: 650, xp: 35, weight: 10 },
    { name: 'Deepwater Eel', coins: 350, xp: 25, weight: 20 },
    { name: 'Abyssal Fish', coins: 2000, xp: 50, weight: 1 }
  ],
  'Frozen Lake': [
    { name: 'Arctic Char', coins: 125, xp: 17, weight: 25 },
    { name: 'Ice Pike', coins: 200, xp: 22, weight: 15 },
    { name: 'Snow Trout', coins: 175, xp: 20, weight: 20 },
    { name: 'Frozen Goldfish', coins: 750, xp: 40, weight: 2 }
  ],
  'Mystery Swamp': [
    { name: 'Gar', coins: 150, xp: 18, weight: 25 },
    { name: 'Bowfin', coins: 175, xp: 20, weight: 20 },
    { name: 'Swamp Catfish', coins: 225, xp: 23, weight: 15 },
    { name: 'Phantom Gar', coins: 1000, xp: 45, weight: 2 }
  ],
  'Fantasy Waters': [
    { name: 'Crystal Fish', coins: 500, xp: 30, weight: 15 },
    { name: 'Glowfin', coins: 350, xp: 25, weight: 20 },
    { name: 'Mystic Koi', coins: 750, xp: 40, weight: 8 },
    { name: 'Celestial Fish', coins: 3000, xp: 60, weight: 1 }
  ],
  'Mountain Reservoir': [
    { name: 'Mountain Trout', coins: 125, xp: 17, weight: 25 },
    { name: 'Walleye', coins: 175, xp: 20, weight: 20 },
    { name: 'Golden Perch', coins: 300, xp: 25, weight: 10 },
    { name: 'King Trout', coins: 1200, xp: 45, weight: 2 }
  ]
};
app.use(cors());
// Preserve the exact request bytes for Kick's RSA webhook signature verification.
app.use('/webhooks/kick', express.raw({ type: 'application/json', limit: '1mb' }));
app.use(express.json({ limit: '32kb' }));
app.get('/', (_req, res) => res.json({ name: 'Kick Fishing Game Server', status: 'running', streams: STREAMS.length, maxPlayersPerStream: MAX_ACTIVE, kickOAuthConfigured: Boolean(KICK_CLIENT_ID && KICK_CLIENT_SECRET), note: 'Player persistence, Kick OAuth, signed webhook receiver, chat commands !join, !profile, !cast, !hook, and !reel, with persistent catch rewards and Kick chat replies are enabled.' }));
app.get('/health', async (_req, res) => {
  let database = 'not configured';
  if (pool) { try { await pool.query('SELECT 1'); database = 'connected'; } catch { database = 'error'; } }
  res.json({ ok: database === 'connected', database, kickOAuthConfigured: Boolean(KICK_CLIENT_ID && KICK_CLIENT_SECRET), uptimeSeconds: Math.floor(process.uptime()) });
});
app.get('/api/streams', (_req, res) => res.json(STREAMS.map(id => { const s = sessions.get(id); return { streamId: id, active: s.active.size, queued: s.queue.length, capacity: MAX_ACTIVE }; })));

async function ensureKickTables() {
  if (!pool) return;
  await pool.query(`CREATE TABLE IF NOT EXISTS kick_connections (
    id INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    kick_user_id TEXT NOT NULL,
    kick_username TEXT NOT NULL,
    access_token TEXT NOT NULL,
    refresh_token TEXT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    scopes TEXT NOT NULL DEFAULT '',
    connected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  )`);
  await pool.query(`CREATE TABLE IF NOT EXISTS kick_webhook_events (
    message_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    broadcaster_user_id TEXT,
    sender_user_id TEXT,
    sender_username TEXT,
    message_content TEXT,
    payload JSONB NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  )`);
}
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
function getLocationInfo() {
  return {
    location: currentLocation,
    changesIn: Math.max(0, nextLocationChange - Date.now())
  };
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

// Kick OAuth 2.1 Authorization Code + PKCE. State and verifier are short-lived and kept server-side.
app.get('/auth/kick', (_req, res) => {
  if (!KICK_CLIENT_ID || !KICK_CLIENT_SECRET) return res.status(503).send('Kick OAuth is not configured yet. Add KICK_CLIENT_ID and KICK_CLIENT_SECRET in Railway Variables.');
  const state = crypto.randomBytes(32).toString('hex');
  const verifier = crypto.randomBytes(48).toString('base64url');
  const challenge = crypto.createHash('sha256').update(verifier).digest('base64url');
  oauthStates.set(state, { verifier, createdAt: Date.now() });
  const url = new URL('https://id.kick.com/oauth/authorize');
  url.search = new URLSearchParams({ client_id: KICK_CLIENT_ID, response_type: 'code', redirect_uri: KICK_REDIRECT_URI, scope: 'user:read channel:read chat:write events:subscribe', state, code_challenge: challenge, code_challenge_method: 'S256' }).toString();
  res.redirect(url.toString());
});
app.get('/auth/kick/callback', async (req, res) => {
  const { code, state, error } = req.query;
  if (error) return res.status(400).send(`Kick authorization was not completed: ${String(error)}`);
  const saved = oauthStates.get(String(state || ''));
  oauthStates.delete(String(state || ''));
  if (!saved || Date.now() - saved.createdAt > 10 * 60 * 1000) return res.status(400).send('Login expired or state did not match. Please start again at /auth/kick.');
  if (!code || !KICK_CLIENT_ID || !KICK_CLIENT_SECRET || !pool) return res.status(503).send('Missing authorization code, Kick credentials, or database connection.');
  try {
    const tokenResponse = await fetch('https://id.kick.com/oauth/token', {
      method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: new URLSearchParams({ grant_type: 'authorization_code', client_id: KICK_CLIENT_ID, client_secret: KICK_CLIENT_SECRET, redirect_uri: KICK_REDIRECT_URI, code: String(code), code_verifier: saved.verifier })
    });
    const tokenData = await tokenResponse.json();
    if (!tokenResponse.ok || !tokenData.access_token || !tokenData.refresh_token) throw new Error(`Kick token exchange failed (${tokenResponse.status}): ${tokenData.error_description || tokenData.error || 'unknown response'}`);

    // Use the authenticated user's profile endpoint to identify the channel owner.
    const meResponse = await fetch('https://api.kick.com/public/v1/users', { headers: { Authorization: `Bearer ${tokenData.access_token}`, Accept: 'application/json' } });
    const meData = await meResponse.json();
    if (!meResponse.ok) throw new Error(`Could not read the authorized Kick profile (${meResponse.status}).`);
    const profile = Array.isArray(meData.data) ? meData.data[0] : meData.data;
    const kickUserId = profile?.user_id ?? profile?.id;
    const username = profile?.name ?? profile?.username ?? profile?.slug;
    if (!kickUserId || !username) throw new Error('Kick authorized the app, but the profile response did not include a user ID and username. No tokens were saved.');

    // Store the broadcaster's tokens server-side in the private database; never return them to the browser.
    await pool.query(`INSERT INTO kick_connections (id,kick_user_id,kick_username,access_token,refresh_token,expires_at,scopes,connected_at,updated_at)
      VALUES (1,$1,$2,$3,$4,NOW() + ($5::text || ' seconds')::interval,$6,NOW(),NOW())
      ON CONFLICT (id) DO UPDATE SET kick_user_id=EXCLUDED.kick_user_id,kick_username=EXCLUDED.kick_username,access_token=EXCLUDED.access_token,refresh_token=EXCLUDED.refresh_token,expires_at=EXCLUDED.expires_at,scopes=EXCLUDED.scopes,updated_at=NOW()`,
      [String(kickUserId), String(username), tokenData.access_token, tokenData.refresh_token, String(Number(tokenData.expires_in || 3600)), String(tokenData.scope || '')]);
    res.status(200).send(`Kick connected successfully as ${String(username).replace(/[<>]/g, '')}. You can close this page and return to Railway. Chat webhook subscriptions are the next setup step.`);
  } catch (e) {
    console.error('Kick OAuth callback failed:', e.message);
    res.status(502).send(`Kick connection failed: ${e.message}. Check Railway logs; do not share your client secret.`);
  }
});
app.get('/api/kick/status', async (_req, res) => {
  if (!pool) return res.status(503).json({ connected: false, error: 'Database is not configured' });
  try {
    const r = await pool.query('SELECT kick_user_id,kick_username,expires_at,scopes,connected_at FROM kick_connections WHERE id=1');
    if (!r.rows[0]) return res.json({ connected: false });
    const c = r.rows[0];
    res.json({ connected: true, username: c.kick_username, userId: c.kick_user_id, expiresAt: c.expires_at, scopes: c.scopes, connectedAt: c.connected_at });
  } catch (e) { res.status(500).json({ connected: false, error: 'Could not read Kick connection status' }); }
});
// Fetch and cache Kick's current public key. Kick can rotate this key, so never hardcode it.
let kickPublicKeyCache = { key: null, fetchedAt: 0 };
async function getKickPublicKey() {
  if (kickPublicKeyCache.key && Date.now() - kickPublicKeyCache.fetchedAt < 60 * 60 * 1000) return kickPublicKeyCache.key;
  const response = await fetch('https://api.kick.com/public/v1/public-key');
  const text = await response.text();
  if (!response.ok) throw new Error(`Kick public key request failed (${response.status})`);
  let key = text.trim();
  try { const parsed = JSON.parse(key); key = parsed.data?.public_key || parsed.public_key || parsed.data || key; } catch {}
  if (typeof key !== 'string' || !key.includes('BEGIN PUBLIC KEY')) throw new Error('Kick public key response was not a PEM public key');
  kickPublicKeyCache = { key, fetchedAt: Date.now() };
  return key;
}

function verifyKickWebhook(req, rawBody) {
  const messageId = req.get('Kick-Event-Message-Id');
  const timestamp = req.get('Kick-Event-Message-Timestamp');
  const signature = req.get('Kick-Event-Signature');
  if (!messageId || !timestamp || !signature) return false;
  const sentAt = Date.parse(timestamp);
  if (!Number.isFinite(sentAt) || Math.abs(Date.now() - sentAt) > 10 * 60 * 1000) return false;
  const signed = Buffer.concat([Buffer.from(`${messageId}.${timestamp}.`), rawBody]);
  try { return crypto.verify('RSA-SHA256', signed, kickPublicKeyCache.key, Buffer.from(signature, 'base64')); }
  catch { return false; }
}

async function sendKickChatMessage(content) {
  const connectionResult = await pool.query('SELECT kick_user_id FROM kick_connections WHERE id=1');
  const connection = connectionResult.rows[0];
  if (!connection) throw new Error('Kick channel is not connected');
  const token = await getFreshKickToken();
  const response = await fetch('https://api.kick.com/public/v1/chat', {
    method: 'POST',
    headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json', Accept: 'application/json' },
    body: JSON.stringify({ broadcaster_user_id: Number(connection.kick_user_id), content: String(content).slice(0, 450), type: 'user' })
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok || data.data?.is_sent === false) {
    throw new Error(`Kick chat send failed (${response.status}): ${data.message || JSON.stringify(data).slice(0, 250)}`);
  }
  console.log('Kick chat reply sent:', String(content).slice(0, 120));
}

async function handleKickChatCommand(payload) {
  const sender = payload.sender || {};
  const broadcaster = payload.broadcaster || {};
  const content = typeof payload.content === 'string' ? payload.content.trim() : '';
  const senderId = sender.user_id ?? sender.id;
  const senderName = String(sender.username || sender.name || 'Angler').slice(0, 40);

  if (!senderId || !content.startsWith('!')) return;

  const streamId = STREAMS[0];
  const [command] = content.toLowerCase().split(/\s+/, 1);

  if (command === '!join') {
    await touchPlayer(String(senderId), senderName);
    await pool.query(
  `UPDATE players
   SET owned_rods = CASE
     WHEN owned_rods @> '["Basic Rod"]'::jsonb THEN owned_rods
     ELSE owned_rods || '["Basic Rod"]'::jsonb
   END,
   equipped_rod = COALESCE(equipped_rod, 'Basic Rod')
   WHERE kick_user_id = $1`,
  [String(senderId)]
);
    const result = joinQueue(streamId, {
      kickUserId: String(senderId),
      displayName: senderName,
      lastActivity: Date.now()
    });

    if (result.status === 'active') {
      await sendKickChatMessage(`${senderName}, you joined the lake! Active players: ${sessions.get(streamId).active.size}/${MAX_ACTIVE}.`);
    } else {
      await sendKickChatMessage(`${senderName}, the lake is full. You're number ${result.position} in the queue.`);
    }
    return;
  }
  if (command === '!queue') {
  const session = sessions.get(streamId);
  const playerId = String(senderId);

  if (session.active.has(playerId)) {
    await sendKickChatMessage(`${senderName}, you're already in the lake!`);
    return;
  }

  const position = session.queue.findIndex(
    p => p.kickUserId === playerId
  );

  if (position !== -1) {
    await sendKickChatMessage(
      `${senderName}, you're number ${position + 1} in the queue.`
    );
    return;
  }

  await sendKickChatMessage(
    `${senderName}, type !join to enter the lake or join the waiting queue.`
  );
  return;
}
  if (command === '!leavequeue') {
  const session = sessions.get(streamId);
  const playerId = String(senderId);

  const oldLength = session.queue.length;

  session.queue = session.queue.filter(
    p => p.kickUserId !== playerId
  );

  if (session.queue.length === oldLength) {
    await sendKickChatMessage(
      `${senderName}, you're not currently in the waiting queue.`
    );
    return;
  }

  broadcast(streamId);

  await sendKickChatMessage(
    `${senderName}, you've left the waiting queue.`
  );
  return;
}
  if (command === '!fishshop') {
  await sendKickChatMessage(
    'Fishing Rod Shop: 20 rods available. Use !rods to view them.'
  );
  return;
}

if (command === '!rods') {
  for (const rod of ROD_TABLE) {
    await sendKickChatMessage(
      `${rod.name}: ${rod.price.toLocaleString()} Fishing Coins`
    );
  }
  return;
}
// BOAT SHOP
if (command === '!boatshop') {
  await sendKickChatMessage(
    'Fishing Coin Boats: Wooden Raft 5,000 | Fishing Canoe 12,000 | Small Jon Boat 25,000 | Aluminum Boat 45,000 | Bass Boat 80,000'
  );

  await sendKickChatMessage(
    'More Fishing Coin Boats: Fishing Skiff 140,000 | Deepwater Cruiser 230,000 | Tournament Vessel 360,000 | Luxury Fishing Yacht 550,000 | Legendary Fishing Yacht 800,000'
  );

  await sendKickChatMessage(
    'Channel Points Boats: Golden Speedboat 5,000 | Phantom Cruiser 10,000 | Dragon Vessel 15,000 | Leviathan Yacht 20,000 | Godly Battleship 25,000'
  );

  await sendKickChatMessage(
    'Type !boats to see the boats. Use !buyboat <boat name> for Fishing Coin boats.'
  );

  return;
}
if (command === '!boats') {
  const coinBoats = BOAT_TABLE.filter(boat => boat.currency === 'coins');
  const pointBoats = BOAT_TABLE.filter(boat => boat.currency === 'channel_points');

  await sendKickChatMessage(
    `Fishing Coin Boats: ${coinBoats.slice(0, 5).map(b => `${b.name} (${b.price.toLocaleString()} coins)`).join(', ')}`
  );

  await sendKickChatMessage(
    `More Fishing Coin Boats: ${coinBoats.slice(5).map(b => `${b.name} (${b.price.toLocaleString()} coins)`).join(', ')}`
  );

  await sendKickChatMessage(
    `Channel Points Boats: ${pointBoats.map(b => `${b.name} (${b.price.toLocaleString()} CP)`).join(', ')}`
  );

  return;
}
if (command === '!myrods') {
  const player = await getPlayer(String(senderId));

  if (!player) {
    await sendKickChatMessage(`${senderName}, type !join first.`);
    return;
  }

  const ownedRods = player.owned_rods || [];

  const rodList = ownedRods.map(name =>
    name === player.equipped_rod ? `${name} (EQUIPPED)` : name
  );

  await sendKickChatMessage(
    `${senderName}'s rods: ${rodList.length ? rodList.join(', ') : 'None'}.`
  );

  return;
}
if (command === '!profile') {
  const player = await getPlayer(String(senderId));

  if (!player) {
    await sendKickChatMessage(`${senderName}, you don't have a fishing profile yet. Type !join to get started.`);
    return;
  }

  await sendKickChatMessage(`${senderName} | Level ${player.level} | XP ${player.xp} | Coins ${player.fishing_coins}.`);
  return;
}
  // EQUIP ROD
if (command === '!equiprod') {
  const rodName = content.trim().split(/\s+/).slice(1).join(' ').toLowerCase();

  const rod = ROD_TABLE.find(
    r => r.name.toLowerCase() === rodName
  );

  if (!rod) {
    await sendKickChatMessage(`${senderName}, use !equiprod followed by a rod name.`);
    return;
  }

  const client = await pool.connect();

  try {
    await client.query('BEGIN');

    const result = await client.query(
      'SELECT owned_rods FROM players WHERE kick_user_id=$1 FOR UPDATE',
      [String(senderId)]
    );

    if (!result.rows[0]) {
      await client.query('ROLLBACK');
      await sendKickChatMessage(`${senderName}, type !join first.`);
      return;
    }

    const ownedRods = result.rows[0].owned_rods || [];

    if (!ownedRods.includes(rod.name)) {
      await client.query('ROLLBACK');
      await sendKickChatMessage(`${senderName}, you don't own the ${rod.name}.`);
      return;
    }

    await client.query(
      'UPDATE players SET equipped_rod=$1, last_seen=NOW() WHERE kick_user_id=$2',
      [rod.name, String(senderId)]
    );

    await client.query('COMMIT');

    await sendKickChatMessage(`${senderName}, you equipped the ${rod.name}!`);

  } catch (e) {
    await client.query('ROLLBACK').catch(() => {});
    console.error('Rod equip failed:', e.message);
    await sendKickChatMessage(`${senderName}, could not equip that rod.`);
  } finally {
    client.release();
  }

  return;
}
  // BUY RODS
if (command === '!buyrod') {
  const args = content.trim().split(/\s+/).slice(1);
  const rodName = args.join(' ').toLowerCase();

  const rod = ROD_TABLE.find(
    r => r.name.toLowerCase() === rodName
  );

  if (!rod) {
    await sendKickChatMessage(
      `${senderName}, use !buyrod followed by a rod name. Type !rods to see the rods.`
    );
    return;
  }

  const client = await pool.connect();

  try {
    await client.query('BEGIN');

    const result = await client.query(
      'SELECT fishing_coins, owned_rods FROM players WHERE kick_user_id=$1 FOR UPDATE',
      [String(senderId)]
    );

    if (!result.rows[0]) {
      await client.query('ROLLBACK');
      await sendKickChatMessage(`${senderName}, type !join first.`);
      return;
    }

    const player = result.rows[0];
    const ownedRods = player.owned_rods || [];

    if (ownedRods.includes(rod.name)) {
      await client.query('ROLLBACK');
      await sendKickChatMessage(`${senderName}, you already own the ${rod.name}.`);
      return;
    }

    if (Number(player.fishing_coins) < rod.price) {
      await client.query('ROLLBACK');
      await sendKickChatMessage(
        `${senderName}, you need ${rod.price.toLocaleString()} coins to buy the ${rod.name}.`
      );
      return;
    }

    ownedRods.push(rod.name);

    await client.query(
      `UPDATE players
       SET fishing_coins = fishing_coins - $1,
           owned_rods = $2::jsonb,
           last_seen = NOW()
       WHERE kick_user_id = $3`,
      [rod.price, JSON.stringify(ownedRods), String(senderId)]
    );

    await client.query('COMMIT');

    await sendKickChatMessage(
      `${senderName}, purchased the ${rod.name} for ${rod.price.toLocaleString()} coins!`
    );

  } catch (e) {
    await client.query('ROLLBACK').catch(() => {});
    console.error('Rod purchase failed:', e.message);
    await sendKickChatMessage(`${senderName}, rod purchase failed. Try again.`);
  } finally {
    client.release();
  }

  return;
}
  // BUY BOATS
if (command === '!buyboat') {
  const boatName = content.trim().split(/\s+/).slice(1).join(' ').toLowerCase();

  const boat = BOAT_TABLE.find(
    b => b.name.toLowerCase() === boatName && b.currency === 'coins'
  );

  if (!boat) {
    await sendKickChatMessage(
      `${senderName}, use !buyboat followed by a Fishing Coin boat name. Type !boats to see them.`
    );
    return;
  }

  const client = await pool.connect();

  try {
    await client.query('BEGIN');

    const result = await client.query(
      'SELECT fishing_coins, owned_boats FROM players WHERE kick_user_id=$1 FOR UPDATE',
      [String(senderId)]
    );

    if (!result.rows[0]) {
      await client.query('ROLLBACK');
      await sendKickChatMessage(`${senderName}, type !join first.`);
      return;
    }

    const player = result.rows[0];
    const ownedBoats = player.owned_boats || [];

    if (ownedBoats.includes(boat.name)) {
      await client.query('ROLLBACK');
      await sendKickChatMessage(`${senderName}, you already own the ${boat.name}.`);
      return;
    }

    if (Number(player.fishing_coins) < boat.price) {
      await client.query('ROLLBACK');
      await sendKickChatMessage(
        `${senderName}, you need ${boat.price.toLocaleString()} coins to buy the ${boat.name}.`
      );
      return;
    }

    ownedBoats.push(boat.name);

    await client.query(
      `UPDATE players
       SET fishing_coins = fishing_coins - $1,
           owned_boats = $2::jsonb,
           last_seen = NOW()
       WHERE kick_user_id = $3`,
      [boat.price, JSON.stringify(ownedBoats), String(senderId)]
    );

    await client.query('COMMIT');

    await sendKickChatMessage(
      `${senderName}, purchased the ${boat.name} for ${boat.price.toLocaleString()} coins!`
    );

  } catch (e) {
    await client.query('ROLLBACK').catch(() => {});
    console.error('Boat purchase failed:', e.message);
    await sendKickChatMessage(`${senderName}, boat purchase failed. Try again.`);
  } finally {
    client.release();
  }

  return;
}
  // EQUIP BOAT
if (command === '!equipboat') {
  const boatName = content.trim().split(/\s+/).slice(1).join(' ').toLowerCase();

  const boat = BOAT_TABLE.find(
    b => b.name.toLowerCase() === boatName
  );

  if (!boat) {
    await sendKickChatMessage(`${senderName}, use !equipboat followed by a boat name.`);
    return;
  }

  const result = await pool.query(
    'SELECT owned_boats FROM players WHERE kick_user_id=$1',
    [String(senderId)]
  );

  if (!result.rows[0]) {
    await sendKickChatMessage(`${senderName}, type !join first.`);
    return;
  }

  const ownedBoats = result.rows[0].owned_boats || [];

  if (!ownedBoats.includes(boat.name)) {
    await sendKickChatMessage(`${senderName}, you don't own the ${boat.name}.`);
    return;
  }

  await pool.query(
    'UPDATE players SET equipped_boat=$1, last_seen=NOW() WHERE kick_user_id=$2',
    [boat.name, String(senderId)]
  );

  await sendKickChatMessage(`${senderName}, you equipped the ${boat.name}!`);
  return;
}
  // MY BOATS
if (command === '!myboats') {
  const result = await pool.query(
    'SELECT owned_boats, equipped_boat FROM players WHERE kick_user_id=$1',
    [String(senderId)]
  );

  if (!result.rows[0]) {
    await sendKickChatMessage(`${senderName}, type !join first.`);
    return;
  }

  const player = result.rows[0];
  const boats = player.owned_boats || [];

  if (boats.length === 0) {
    await sendKickChatMessage(`${senderName}, you don't own any boats yet. Type !boats to see the boats available.`);
    return;
  }

  await sendKickChatMessage(
    `${senderName}'s boats: ${boats.map(b => b === player.equipped_boat ? `${b} (EQUIPPED)` : b).join(', ')}`
  );

  return;
}
  // SELL FISH
  if (command === '!sell' || command === '!sellall') {
    const client = await pool.connect();

    try {
      await client.query('BEGIN');

      const result = await client.query(
        'SELECT inventory FROM players WHERE kick_user_id=$1 FOR UPDATE',
        [String(senderId)]
      );

      if (!result.rows[0]) {
        await client.query('ROLLBACK');
        await sendKickChatMessage(`${senderName}, type !join first.`);
        return;
      }

      const inventory = result.rows[0].inventory || {};
      let itemsToSell = [];
      let totalCoins = 0;

     if (command === '!sellall') {
  for (const [fishName, ownedAmount] of Object.entries(inventory)) {
    const amount = Number(ownedAmount || 0);

    const fish = (LOCATION_FISH_TABLE[currentLocation] || [])
      .find(f => f.name === fishName)
      || FISH_TABLE.find(f => f.name === fishName);

    if (fish && amount > 0) {
      itemsToSell.push({ fish, amount });
      totalCoins += fish.coins * amount;
          } else {
      } else {
        const args = content.trim().split(/\s+/).slice(1);
        let amount = 1;

        if (args.length && /^\d+$/.test(args[args.length - 1])) {
          amount = Number(args.pop());
        }

        const fishName = args.join(' ').toLowerCase();
        const fish = (LOCATION_FISH_TABLE[currentLocation] || []).find(f => f.name.toLowerCase() === fishName)
  || FISH_TABLE.find(f => f.name.toLowerCase() === fishName);

        if (!fish || !Number.isSafeInteger(amount) || amount < 1) {
          await client.query('ROLLBACK');
          await sendKickChatMessage(`${senderName}, use !sell Bass or !sell Bass 5.`);
          return;
        }

        const owned = Number(inventory[fish.name] || 0);

        if (owned < amount) {
          await client.query('ROLLBACK');
          await sendKickChatMessage(`${senderName}, you only have ${owned} ${fish.name}.`);
          return;
        }

        itemsToSell.push({ fish, amount });
        totalCoins = fish.coins * amount;
      }

      if (!itemsToSell.length) {
        await client.query('ROLLBACK');
        await sendKickChatMessage(`${senderName}, you have no fish to sell.`);
        return;
      }

      for (const item of itemsToSell) {
        inventory[item.fish.name] =
          Number(inventory[item.fish.name] || 0) - item.amount;
      }

      await client.query(
        `UPDATE players
         SET inventory=$1::jsonb,
             fishing_coins=fishing_coins+$2,
             last_seen=NOW()
         WHERE kick_user_id=$3`,
        [JSON.stringify(inventory), totalCoins, String(senderId)]
      );

      await client.query('COMMIT');

      await sendKickChatMessage(
        `${senderName}, sold ${itemsToSell.map(i => `${i.amount} ${i.fish.name}`).join(', ')} for ${totalCoins} coins!`
      );

    } catch (e) {
      await client.query('ROLLBACK').catch(() => {});
      console.error('Fish selling failed:', e.message);
      await sendKickChatMessage(`${senderName}, selling failed. Please try again.`);
    } finally {
      client.release();
    }

    return;
  }
if (command === '!location') {
  await sendKickChatMessage(
    `Everyone is currently fishing at ${currentLocation}!`
  );
  return;
}
  // FISH, INVENTORY, WALLET AND COLLECTION
  if (['!fish', '!inventory', '!wallet', '!collection'].includes(command)) {
    const player = await getPlayer(String(senderId));

    if (!player) {
      await sendKickChatMessage(`${senderName}, type !join first to create your fishing profile.`);
      return;
    }

    if (command === '!wallet') {
      await sendKickChatMessage(`${senderName}, you have ${player.fishing_coins} coins.`);
      return;
    }

    const fishInventory = player.inventory || {};
    const fishCollection = player.collection || {};

    if (command === '!fish' || command === '!inventory') {
      const caughtFish = Object.entries(fishInventory)
        .filter(([name, amount]) => Number(amount) > 0)
        .map(([name, amount]) => `${name}: ${amount}`);

      const fishText = caughtFish.length
        ? caughtFish.join(', ')
        : 'No fish caught yet';

      if (command === '!fish') {
        await sendKickChatMessage(`${senderName}'s fish: ${fishText}.`);
      } else {
        await sendKickChatMessage(`${senderName}'s inventory: ${fishText}. Rod: ${player.equipped_rod || 'None'}. Boat: ${player.equipped_boat || 'None'}.`);
      }
      return;
    }

    if (command === '!collection') {
      const collectedFish = Object.entries(fishCollection)
        .filter(([name, amount]) => Number(amount) > 0)
        .map(([name, amount]) => `${name}: ${amount}`);

      await sendKickChatMessage(`${senderName}'s collection: ${collectedFish.length ? collectedFish.join(', ') : 'Empty'}.`);
      return;
    }
  }

  // FISHING
  if (['!cast', '!hook', '!reel'].includes(command)) {
    const session = sessions.get(streamId);
    const activePlayer = session?.active.get(String(senderId));

    if (!activePlayer) {
      await sendKickChatMessage(`${senderName}, join the lake first with !join.`);
      return;
    }

    activePlayer.lastActivity = Date.now();
    const stateKey = `${streamId}:${senderId}`;

    if (command === '!cast') {
      const existingState = fishingStates.get(stateKey);

      if (existingState) {
        await sendKickChatMessage(`${senderName}, your line is already in the water. Wait for a bite or finish your current catch.`);
        return;
      }

      const lastCast = castCooldowns.get(stateKey) || 0;
      const remaining = 5000 - (Date.now() - lastCast);

      if (remaining > 0) {
        await sendKickChatMessage(`${senderName}, wait ${Math.ceil(remaining / 1000)} more second(s) before casting again.`);
        return;
      }

      castCooldowns.set(stateKey, Date.now());

      const state = {
        phase: 'waiting',
        displayName: senderName,
        createdAt: Date.now(),
        biteTimer: null,
        expireTimer: null
      };

      fishingStates.set(stateKey, state);
      await sendKickChatMessage(`${senderName} cast their line! Watch for a bite...`);

      const biteDelay = 5000 + Math.floor(Math.random() * 7000);

      state.biteTimer = setTimeout(async () => {
        if (fishingStates.get(stateKey) !== state) return;

        state.phase = 'biting';

        try {
          await sendKickChatMessage(`${senderName}, YOU GOT A BITE! Type !hook now!`);
        } catch (e) {
          console.error('Could not announce fish bite:', e.message);
        }

        state.expireTimer = setTimeout(async () => {
          if (fishingStates.get(stateKey) !== state) return;

          fishingStates.delete(stateKey);

          try {
            await sendKickChatMessage(`${senderName}, the fish got away! Type !cast to try again.`);
          } catch (e) {
            console.error('Could not announce escaped fish:', e.message);
          }
        }, 8000);
      }, biteDelay);

      return;
    }

    const state = fishingStates.get(stateKey);

    if (command === '!hook') {
      if (!state || state.phase !== 'biting') {
        await sendKickChatMessage(`${senderName}, there isn't a bite right now. Type !cast to fish.`);
        return;
      }

      clearTimeout(state.expireTimer);
      state.phase = 'hooked';

      await sendKickChatMessage(`${senderName}, fish hooked! Type !reel to bring it in!`);
      return;
    }

    if (!state || state.phase !== 'hooked') {
      await sendKickChatMessage(`${senderName}, you need to hook a fish first. Type !cast and wait for a bite.`);
      return;
    }

    clearTimeout(state.biteTimer);
    clearTimeout(state.expireTimer);
    fishingStates.delete(stateKey);

    const rodResult = await pool.query(
  'SELECT equipped_rod FROM players WHERE kick_user_id=$1',
  [String(senderId)]
);

const equippedRod = ROD_TABLE.find(
  rod => rod.name === rodResult.rows[0]?.equipped_rod
);

const rodBonus = equippedRod ? equippedRod.bonus : 0;
const boatResult = await pool.query(
  'SELECT equipped_boat FROM players WHERE kick_user_id=$1',
  [String(senderId)]
);

const equippedBoat = BOAT_TABLE.find(
  boat => boat.name === boatResult.rows[0]?.equipped_boat
);

const boatBonus = equippedBoat ? equippedBoat.bonus : 0;
const totalGearBonus = rodBonus + boatBonus;
const adjustedFish = (LOCATION_FISH_TABLE[currentLocation] || FISH_TABLE).map((fish, index) => ({
  ...fish,
  adjustedWeight: fish.weight * (1 + totalGearBonus * index * 0.015)
}));

const totalWeight = adjustedFish.reduce(
  (sum, fish) => sum + fish.adjustedWeight, 0
);

let roll = Math.random() * totalWeight;
let caught = adjustedFish[0];

for (const fish of adjustedFish) {
  roll -= fish.adjustedWeight;
  if (roll <= 0) {
    caught = fish;
    break;
  }
}

    const reward = await pool.query(
      `UPDATE players SET
        fishing_coins = fishing_coins + $2,
        xp = xp + $3,
        level = GREATEST(level, FLOOR(SQRT((xp + $3)::numeric / 100))::int + 1),
        inventory = jsonb_set(inventory, ARRAY[$1], to_jsonb(COALESCE((inventory->>$1)::int, 0) + 1), true),
        collection = jsonb_set(collection, ARRAY[$1], to_jsonb(COALESCE((collection->>$1)::int, 0) + 1), true),
        last_seen = NOW()
       WHERE kick_user_id = $4
       RETURNING fishing_coins, xp, level`,
      [caught.name, caught.coins, caught.xp, String(senderId)]
    );

    const updated = reward.rows[0];

    await sendKickChatMessage(`${senderName} caught a ${caught.name}! +${caught.coins} coins, +${caught.xp} XP. Total coins: ${updated.fishing_coins}.`);
    return;
  }
}

async function getFreshKickToken() {
  const found = await pool.query('SELECT * FROM kick_connections WHERE id=1');
  const connection = found.rows[0];
  if (!connection) throw new Error('Kick channel has not been connected yet');
  if (new Date(connection.expires_at).getTime() > Date.now() + 60_000) return connection.access_token;
  const response = await fetch('https://id.kick.com/oauth/token', {
    method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams({ grant_type: 'refresh_token', client_id: KICK_CLIENT_ID, client_secret: KICK_CLIENT_SECRET, refresh_token: connection.refresh_token })
  });
  const data = await response.json();
  if (!response.ok || !data.access_token) throw new Error(`Kick token refresh failed (${response.status}): ${data.error_description || data.error || 'unknown response'}`);
  await pool.query(`UPDATE kick_connections SET access_token=$1, refresh_token=$2, expires_at=NOW() + ($3::text || ' seconds')::interval, scopes=$4, updated_at=NOW() WHERE id=1`,
    [data.access_token, data.refresh_token || connection.refresh_token, String(Number(data.expires_in || 3600)), String(data.scope || connection.scopes || '')]);
  return data.access_token;
}

app.post('/webhooks/kick', async (req, res) => {
  const rawBody = req.body;
  if (!Buffer.isBuffer(rawBody)) return res.status(400).send('Expected raw JSON body');
  try {
    await getKickPublicKey();
    if (!verifyKickWebhook(req, rawBody)) return res.status(401).send('Invalid Kick webhook signature');
    const payload = JSON.parse(rawBody.toString('utf8'));
    const eventType = req.get('Kick-Event-Type') || 'unknown';
    const messageId = req.get('Kick-Event-Message-Id');
    const sender = payload.sender || {};
    const broadcaster = payload.broadcaster || {};
    const inserted = await pool.query(`INSERT INTO kick_webhook_events
      (message_id,event_type,broadcaster_user_id,sender_user_id,sender_username,message_content,payload)
      VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb) ON CONFLICT (message_id) DO NOTHING RETURNING message_id`,
      [messageId, eventType, broadcaster.user_id ? String(broadcaster.user_id) : null, sender.user_id ? String(sender.user_id) : null, sender.username || null, typeof payload.content === 'string' ? payload.content : null, JSON.stringify(payload)]);
    if (inserted.rowCount) {
      if (eventType === 'chat.message.sent') {
        console.log(`Kick chat received: ${String(sender.username || 'unknown').slice(0,40)}: ${String(payload.content || '').slice(0,300)}`);
        await handleKickChatCommand(payload);
      } else console.log(`Kick webhook received: ${eventType}`);
    }
    return res.status(200).send('ok');
  } catch (e) {
    console.error('Kick webhook handler failed:', e.message);
    return res.status(500).send('Webhook processing failed');
  }
});

app.get('/api/kick/webhook-status', async (_req, res) => {
  if (!pool) return res.status(503).json({ configured: false });
  try {
    const count = await pool.query('SELECT COUNT(*)::int AS total FROM kick_webhook_events');
    const latest = await pool.query('SELECT event_type, sender_username, received_at FROM kick_webhook_events ORDER BY received_at DESC LIMIT 1');
    res.json({ webhookEndpoint: '/webhooks/kick', storedEvents: count.rows[0].total, latestEvent: latest.rows[0] || null });
  } catch { res.status(500).json({ error: 'Could not read webhook status' }); }
});

async function subscribeToKickChat() {
  if (!KICK_AUTO_SUBSCRIBE || !pool || !KICK_CLIENT_ID || !KICK_CLIENT_SECRET) return;
  try {
    const connectionResult = await pool.query('SELECT kick_user_id FROM kick_connections WHERE id=1');
    const connection = connectionResult.rows[0];
    if (!connection) throw new Error('Kick channel is not connected; authorize at /auth/kick first');
    const broadcasterUserId = Number(connection.kick_user_id);
    if (!Number.isSafeInteger(broadcasterUserId) || broadcasterUserId <= 0) throw new Error('Stored Kick broadcaster user ID is invalid');

    const token = await getFreshKickToken();
    const subscriptionsUrl = new URL('https://api.kick.com/public/v1/events/subscriptions');
    subscriptionsUrl.searchParams.set('broadcaster_user_id', String(broadcasterUserId));
    const existingResponse = await fetch(subscriptionsUrl, { headers: { Authorization: `Bearer ${token}`, Accept: 'application/json' } });
    const existingData = await existingResponse.json();
    if (!existingResponse.ok) throw new Error(`Could not list existing subscriptions (${existingResponse.status}): ${JSON.stringify(existingData).slice(0,300)}`);
    const existing = Array.isArray(existingData.data) ? existingData.data : [];
    if (existing.some(item => (item.event || item.name) === 'chat.message.sent' && Number(item.version) === 1)) {
      console.log('Kick chat webhook subscription already exists for broadcaster', broadcasterUserId);
      return;
    }
    const response = await fetch('https://api.kick.com/public/v1/events/subscriptions', {
      method: 'POST', headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json', Accept: 'application/json' },
      body: JSON.stringify({ broadcaster_user_id: broadcasterUserId, method: 'webhook', events: [{ name: 'chat.message.sent', version: 1 }] })
    });
    const data = await response.json();
    if (!response.ok) throw new Error(`Kick subscription failed (${response.status}): ${data.message || JSON.stringify(data).slice(0,300)}`);
    console.log('Kick chat subscription response:', JSON.stringify(data));
  } catch (e) { console.error('Kick chat auto-subscribe failed:', e.message); }
}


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
setInterval(async () => {
  const now = Date.now();
  const remaining = nextLocationChange - now;

  // Send a warning 60 seconds before the move
  if (remaining <= 60 * 1000 && remaining > 0 && !locationWarningSent) {
    locationWarningSent = true;

    try {
      await sendKickChatMessage(
        `Heads up! Everyone will move from ${currentLocation} in 60 seconds!`
      );
    } catch (e) {
      console.error('Location warning failed:', e.message);
    }
  }

  // Move everyone to a random new location
  if (remaining <= 0) {
    const previousLocation = currentLocation;
    const choices = LOCATIONS.filter(location => location !== previousLocation);

    currentLocation = choices[Math.floor(Math.random() * choices.length)];
    nextLocationChange = now + 30 * 60 * 1000;
    locationWarningSent = false;

    try {
      await sendKickChatMessage(
        `The lake has moved! Everyone is now fishing at ${currentLocation}!`
      );
    } catch (e) {
      console.error('Location change announcement failed:', e.message);
    }
  }
}, 5000).unref();
async function start() {
  try { await ensureKickTables(); } catch (e) { console.error('Database setup failed:', e.message); }
  server.listen(PORT, () => console.log(`Fishing server listening on ${PORT}; streams=${STREAMS.join(',')}; kickOAuth=${Boolean(KICK_CLIENT_ID && KICK_CLIENT_SECRET)}`));
  setTimeout(subscribeToKickChat, 5000).unref();
}
start();
