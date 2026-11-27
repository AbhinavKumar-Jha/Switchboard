# Switchboard

A fault-tolerant, multi-tenant shared team inbox built with Node.js, TypeScript, Express, MongoDB, Redis, WebSockets, and React.

## Architecture Overview

- **Backend (`scaffold/server`)**: Express HTTP and WebSocket (`ws`) server backed by MongoDB for durable persistence and Redis for cross-instance coordination, rate limiting, sequence numbering, and pub/sub fan-out.
- **Frontend (`scaffold/web`)**: React + Vite SPA supporting OIDC PKCE workspace login, workspace switching, paginated conversations, atomic claim/release, close/reopen, live outbound delivery statuses (`queued` -> `sent` -> `delivered` / `failed`), real-time WebSocket updates with gap replay, and client-side end-to-end encrypted internal notes (`Web Crypto API` PBKDF2 + AES-GCM-256).

## Running Locally

### 1. Start Backing Services
With Docker:
```bash
npm run up
```

Or with local MongoDB (:27017), Redis (:6379), and Node mocks (:4010, :4020, :4030):
```bash
npm run mocks
```

2. Install Dependencies
```bash
npm run scaffold:install
```
3. Run Server and Web App
```bash
# Terminal 1: API & WebSocket server on :4000
npm --prefix scaffold/server start

# Terminal 2: Vite frontend dev server on :5173 (proxies /api, /auth, /ws to :4000)
npm --prefix scaffold/web run dev
```
Open http://localhost:5173 and sign in via the Mock IdP (u_ada, u_ben, u_cai, u_eli).


Running Verification Checks
Ensure no manual server is listening on :4000, then run:

```bash
# Quick check (Level 1)
npm run check

# Full check (Levels 1, 2, 3, and 5 -> writes CHECK_REPORT.json)
npm run check:full
```

