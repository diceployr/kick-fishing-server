[README.md](https://github.com/user-attachments/files/36873903/README.md)
# Kick Fishing Game — saved player account foundation

This update preserves the existing two-stream server, 15 active slots per stream, separate queues, and 3-minute gameplay AFK timeout. The PostgreSQL `players` table stores a single account keyed by Kick user ID, with shared coins, XP, level, inventory, fish collection, owned rods/boats, equipped gear, and the first Dice Fish timestamp.

## Important: not a live Kick integration yet

This is still a development foundation. It does **not** authenticate Kick users, connect to Kick chat, implement fishing/economy commands, or provide the 3D OBS overlay. The `/api/dev/*` endpoints accept caller-supplied IDs and are for private testing only. Keep `ENABLE_DEV_ENDPOINTS` unset/false on a public deployment. Never expose database credentials.

## Deploy

1. Replace the existing `server.js`, `schema.sql`, and `README.md` in the GitHub `kick-fishing-server` folder with these files.
2. Commit the changes. Railway should automatically redeploy the connected GitHub service.
3. Confirm `/health` still reports `{"ok":true,"database":"connected",...}`.
4. Leave `ENABLE_DEV_ENDPOINTS` unset. We will only enable private test endpoints briefly if we need to test account persistence, then turn them back off.

The schema uses `CREATE TABLE IF NOT EXISTS` and does not delete existing player data. If the `players` table already exists, the schema leaves it intact.
