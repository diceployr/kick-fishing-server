# Kick Fishing Game — backend starter

This is a starter backend for the planned two-streamer shared fishing game. It includes an Express/Socket.IO server, PostgreSQL player table, two separate stream sessions, 15 active slots per stream, per-stream waiting queues, and a 3-minute gameplay inactivity timeout.

## Important status

This is infrastructure scaffolding, **not the finished game**. It does not yet connect to Kick chat, authenticate Kick users, implement fishing/catch/economy commands, or render the 3D OBS overlay. The `/api/dev/*` routes are temporary test endpoints and must remain disabled outside private testing.

## Run locally

1. Install Node.js 20 or newer.
2. Run `npm install`.
3. Create a `.env` file using `.env.example` and set `DATABASE_URL`.
4. Run the SQL in `schema.sql` against your PostgreSQL database.
5. Run `npm start`.

## Deploy on Railway

1. Push these files to a GitHub repository.
2. In Railway, open the `kick-fishing-server` service and connect the GitHub repository.
3. Add a reference variable `DATABASE_URL` pointing to the Postgres service's `DATABASE_URL`.
4. Deploy. Railway should detect `npm start` from `package.json`.
5. Check `/health` on the generated public domain.

Do not publish database credentials or enable development endpoints on a public deployment.
