[README.md](https://github.com/user-attachments/files/36873813/README.md)
# Kick Fishing Game Server — starter backend

Node.js/Express + Socket.IO + PostgreSQL foundation for two participating Kick streamers.

## Current scope
- One shared PostgreSQL player profile per Kick user ID.
- Profile fields for coins, XP, level, inventory, fish collection, rods, boats, bait, lures and equipped gear.
- Two separate stream sessions (`stream-one` and `stream-two`).
- 15 active players per stream and a separate in-memory waiting queue per stream.
- Three-minute gameplay inactivity removal and automatic queue promotion.
- Socket.IO lake updates for browser overlays.
- Database schema is automatically initialized/upgraded at server startup.

## Railway deployment
- Set the service Root Directory to `/kick-fishing-server`.
- Builder: Railpack.
- Start command can remain blank; `npm start` is detected from package.json.
- Add `DATABASE_URL` as a Railway reference to `${{Postgres.DATABASE_URL}}`.
- The service listens on `process.env.PORT`.

## Important before going live
This is a backend foundation, not a finished game. Kick OAuth/chat integration, verified Kick user identity, actual fishing command/gameplay logic, persistent active sessions/queues, anti-abuse protections and the 3D overlay still need implementation and testing. Do not enable development endpoints on a public production deployment. The `/api/dev/*` routes are disabled unless `ENABLE_DEV_ENDPOINTS=true`.

## Local development
Node.js 20+ required.

```bash
npm install
cp .env.example .env
npm start
```

The server automatically runs `schema.sql` when `DATABASE_URL` is configured.
