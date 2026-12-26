-- Persistent player accounts shared by both stream sessions.
-- Safe to run repeatedly; creates tables only when they do not already exist.
CREATE TABLE IF NOT EXISTS players (
  kick_user_id TEXT PRIMARY KEY,
  display_name TEXT NOT NULL DEFAULT 'Angler',
  fishing_coins BIGINT NOT NULL DEFAULT 0 CHECK (fishing_coins >= 0),
  xp BIGINT NOT NULL DEFAULT 0 CHECK (xp >= 0),
  level INTEGER NOT NULL DEFAULT 1 CHECK (level >= 1),
  inventory JSONB NOT NULL DEFAULT '{}'::jsonb,
  collection JSONB NOT NULL DEFAULT '{}'::jsonb,
  owned_rods JSONB NOT NULL DEFAULT '[]'::jsonb,
  owned_boats JSONB NOT NULL DEFAULT '[]'::jsonb,
  equipped_rod TEXT,
  equipped_boat TEXT,
  first_dice_fish_at TIMESTAMPTZ,
  last_seen TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS stream_sessions (
  stream_id TEXT PRIMARY KEY,
  display_name TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
INSERT INTO stream_sessions (stream_id, display_name)
VALUES ('stream-one','Streamer One'), ('stream-two','Streamer Two')
ON CONFLICT (stream_id) DO NOTHING;
