import crypto from 'node:crypto';
import path from 'node:path';
import fs from 'node:fs';
import { fileURLToPath } from 'node:url';
import { createServer } from 'node:http';
import express, { type Request, type Response, type NextFunction } from 'express';
import { config } from './config.js';
import {
  getDb,
  type ConversationDoc,
  type MessageDoc,
  type PrivateNoteDoc,
  type ProcessedEventDoc,
} from './db.js';
import { getRedis } from './redis.js';
import {
  attachWebSocketServer,
  publishWorkspaceEvent,
} from './realtime.js';
import {
  enqueueReply,
  startOutboxWorker,
  STATUS_RANK,
} from './outbox.js';
import {
  handleCallback,
  handleLogin,
  handleLogout,
  requireAuth,
  resolveSessionFromRequest,
  type UserSession,
} from './auth.js';

const app = express();

// CORS for Vite dev server
app.use((req, res, next) => {
  const origin = req.headers.origin;
  if (origin && (origin === config.webOrigin || origin.startsWith('http://localhost:'))) {
    res.setHeader('Access-Control-Allow-Origin', origin);
    res.setHeader('Access-Control-Allow-Credentials', 'true');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization, x-grader-token');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, PATCH, DELETE, OPTIONS');
  }
  if (req.method === 'OPTIONS') {
    res.status(204).end();
    return;
  }
  next();
});

// 1. Health check
app.get('/healthz', async (_req, res) => {
  try {
    await getDb();
    await getRedis().ping();
    res.json({ ok: true });
  } catch {
    res.status(503).json({ ok: false });
  }
});

// 2. Pigeon Webhook (uses raw body for exact HMAC verification)
function verifyPigeonSignature(rawBody: Buffer, sigHeader: string | undefined): boolean {
  if (!sigHeader || typeof sigHeader !== 'string') return false;

  let timestampStr = '';
  const signatures: string[] = [];

  for (const part of sigHeader.split(',')) {
    const [k, v] = part.trim().split('=');
    if (k === 't' && v) timestampStr = v;
    if (k === 'v1' && v) signatures.push(v);
  }

  if (!timestampStr || signatures.length === 0) return false;
  const ts = Number(timestampStr);
  if (!Number.isFinite(ts)) return false;

  // Reject timestamps older than 5 minutes (300 seconds)
  const nowSec = Math.floor(Date.now() / 1000);
  if (nowSec - ts > 300) return false;

  const signedPayload = Buffer.concat([
    Buffer.from(`${timestampStr}.`, 'utf8'),
    rawBody,
  ]);
  const expectedHex = crypto
    .createHmac('sha256', config.pigeon.webhookSecret)
    .update(signedPayload)
    .digest('hex');
  const expectedBuf = Buffer.from(expectedHex, 'hex');

  for (const sig of signatures) {
    if (!/^[0-9a-fA-F]+$/.test(sig) || sig.length !== expectedHex.length) continue;
    const actualBuf = Buffer.from(sig, 'hex');
    if (crypto.timingSafeEqual(expectedBuf, actualBuf)) {
      return true;
    }
  }
  return false;
}

app.post(
  '/webhooks/pigeon',
  express.raw({ type: '*/*', limit: '1mb' }),
  async (req, res) => {
    try {
      const rawBody = Buffer.isBuffer(req.body) ? req.body : Buffer.from('');
      const sigHeader = req.header('x-pigeon-signature');

      if (!verifyPigeonSignature(rawBody, sigHeader)) {
        res.status(401).json({ error: 'Invalid signature or expired timestamp' });
        return;
      }

      let event: Record<string, unknown>;
      try {
        event = JSON.parse(rawBody.toString('utf8')) as Record<string, unknown>;
        if (!event || typeof event !== 'object' || Array.isArray(event)) {
          res.status(400).json({ error: 'Invalid JSON object' });
          return;
        }
      } catch {
        res.status(400).json({ error: 'Malformed JSON' });
        return;
      }

      const eventId = String(event.id || req.header('x-pigeon-event-id') || '');
      const eventType = String(event.type || '');
      const workspace = String(event.workspace || '');
      const occurredAt = event.occurred_at ? new Date(String(event.occurred_at)) : new Date();
      const validOccurredAt = Number.isNaN(occurredAt.getTime()) ? new Date() : occurredAt;

      // Unknown workspace -> 2xx and ignore
      if (!workspace || !config.pigeon.apiKeys[workspace]) {
        res.status(200).json({ ok: true, ignored: 'unknown_workspace' });
        return;
      }

      const db = await getDb();

      // Atomic idempotency check by event id
      if (eventId) {
        try {
          await db.collection<ProcessedEventDoc>('events').insertOne({
            _id: eventId,
            workspace,
            type: eventType,
            received_at: new Date(),
          });
        } catch (err: unknown) {
          if ((err as { code?: number })?.code === 11000) {
            res.status(200).json({ ok: true, duplicate: true });
            return;
          }
          throw err;
        }
      }

      const data = (event.data && typeof event.data === 'object' ? event.data : {}) as Record<
        string,
        unknown
      >;

      if (eventType === 'message.inbound') {
        const messageId = String(data.message_id || '');
        const contact = String(data.from || '');
        const text = String(data.text || '');

        if (!messageId || !contact) {
          res.status(200).json({ ok: true, ignored: 'missing_fields' });
          return;
        }

        const msgInsert = await db.collection<MessageDoc>('messages').updateOne(
          { _id: messageId },
          {
            $setOnInsert: {
              workspace,
              contact,
              direction: 'inbound',
              text,
              occurred_at: validOccurredAt,
              created_at: new Date(),
            },
          },
          { upsert: true }
        );

        const convId = `${workspace}:${contact}`;
        await db.collection<ConversationDoc>('conversations').updateOne(
          { _id: convId },
          {
            $setOnInsert: {
              workspace,
              contact,
              assignee: null,
              created_at: validOccurredAt,
            },
            $set: {
              status: 'open',
              last_message_text: text,
            },
            $max: {
              last_activity: validOccurredAt,
            },
          },
          { upsert: true }
        );

        if (msgInsert.upsertedCount > 0) {
          await publishWorkspaceEvent(workspace, {
            type: 'message.inbound',
            contact,
            message_id: messageId,
            text,
            direction: 'inbound',
            occurred_at: validOccurredAt.toISOString(),
          });
        }

        res.status(200).json({ ok: true });
        return;
      }

      if (eventType === 'message.status') {
        const clientRef = String(data.client_ref || '');
        const pigeonId = data.message_id ? String(data.message_id) : null;
        const status = String(data.status || '');
        const newRank = STATUS_RANK[status];

        if (!clientRef || newRank === undefined) {
          res.status(200).json({ ok: true, ignored: 'unknown_status' });
          return;
        }

        const existing = await db.collection<MessageDoc>('messages').findOne({
          _id: clientRef,
          workspace,
          direction: 'outbound',
        });

        // Status for a message we never sent -> 2xx and ignore
        if (!existing) {
          res.status(200).json({ ok: true, ignored: 'unknown_message' });
          return;
        }

        const updated = await db.collection<MessageDoc>('messages').findOneAndUpdate(
          {
            _id: clientRef,
            workspace,
            status_rank: { $lt: newRank },
          },
          {
            $set: {
              status: status as MessageDoc['status'],
              status_rank: newRank,
              ...(pigeonId ? { pigeon_id: pigeonId } : {}),
            },
          },
          { returnDocument: 'after' }
        );

        if (updated) {
          await publishWorkspaceEvent(workspace, {
            type: 'message.status',
            contact: existing.contact,
            client_ref: clientRef,
            ...(pigeonId ? { message_id: pigeonId } : {}),
            status,
          });
        }

        res.status(200).json({ ok: true });
        return;
      }

      // Unknown event type -> 2xx so Pigeon does not retry
      res.status(200).json({ ok: true, ignored: 'unknown_event_type' });
    } catch (err) {
      // Never return 5xx on malformed input; log unexpected storage errors
      console.error('Webhook error:', err);
      res.status(400).json({ error: 'Webhook processing error' });
    }
  }
);

// JSON body parser for all other routes
app.use(express.json({ limit: '1mb' }));

// Shared claim logic used by both /__grader/claim and /api/conversations/:contact/claim
async function claimConversation(params: {
  workspace: string;
  contact: string;
  agent: string | null;
}): Promise<{ status: 200 | 409; conversation: ConversationDoc }> {
  const { workspace, contact, agent } = params;
  const db = await getDb();
  const convId = `${workspace}:${contact}`;
  const now = new Date();

  if (agent === null) {
    const updated = await db.collection<ConversationDoc>('conversations').findOneAndUpdate(
      { _id: convId },
      {
        $setOnInsert: {
          workspace,
          contact,
          status: 'open',
          last_message_text: '',
          last_activity: now,
          created_at: now,
        },
        $set: { assignee: null },
      },
      { upsert: true, returnDocument: 'after' }
    );
    await publishWorkspaceEvent(workspace, {
      type: 'conversation.assigned',
      contact,
      assignee: null,
    });
    return { status: 200, conversation: updated! };
  }

  // Ensure document exists first without overwriting an existing assignee
  await db.collection<ConversationDoc>('conversations').updateOne(
    { _id: convId },
    {
      $setOnInsert: {
        workspace,
        contact,
        assignee: null,
        status: 'open',
        last_message_text: '',
        last_activity: now,
        created_at: now,
      },
    },
    { upsert: true }
  );

  // Atomic compare-and-swap: succeed only if unassigned OR already held by this exact agent
  const claimed = await db.collection<ConversationDoc>('conversations').findOneAndUpdate(
    {
      _id: convId,
      $or: [{ assignee: null }, { assignee: agent }],
    },
    {
      $set: { assignee: agent },
    },
    { returnDocument: 'after' }
  );

  if (claimed) {
    await publishWorkspaceEvent(workspace, {
      type: 'conversation.assigned',
      contact,
      assignee: agent,
    });
    return { status: 200, conversation: claimed };
  }

  const current = await db.collection<ConversationDoc>('conversations').findOne({ _id: convId });
  return { status: 409, conversation: current! };
}

// 3. Grader Endpoints
function requireGrader(req: Request, res: Response, next: NextFunction): void {
  const token = req.header('x-grader-token');
  if (!token || token !== config.graderToken) {
    res.status(401).json({ error: 'Invalid grader token' });
    return;
  }
  next();
}

app.post('/__grader/reset', requireGrader, async (_req, res) => {
  const db = await getDb();
  await Promise.all([
    db.collection('events').deleteMany({}),
    db.collection('conversations').deleteMany({}),
    db.collection('messages').deleteMany({}),
    db.collection('notes').deleteMany({}),
  ]);

  const redis = getRedis();
  const keysToDelete: string[] = [];
  for (const pattern of ['ws:*', 'pigeon:*']) {
    let cursor = '0';
    do {
      const [nextCursor, keys] = await redis.scan(cursor, 'MATCH', pattern, 'COUNT', 200);
      cursor = nextCursor;
      keysToDelete.push(...keys);
    } while (cursor !== '0');
  }
  if (keysToDelete.length > 0) {
    await redis.del(...keysToDelete);
  }

  res.status(200).json({ ok: true });
});

app.get('/__grader/snapshot', requireGrader, async (_req, res) => {
  const db = await getDb();
  const [conversations, messages] = await Promise.all([
    db.collection<ConversationDoc>('conversations').find({}).toArray(),
    db
      .collection<MessageDoc>('messages')
      .find({})
      .sort({ occurred_at: 1, _id: 1 })
      .toArray(),
  ]);

  const workspaces: Record<
    string,
    {
      contacts: Record<string, { inbound: string[]; assignee: string | null }>;
      outbound: Record<string, string>;
    }
  > = {};

  for (const wsId of Object.keys(config.pigeon.apiKeys)) {
    workspaces[wsId] = { contacts: {}, outbound: {} };
  }

  const ensureWs = (wsId: string) => {
    if (!workspaces[wsId]) {
      workspaces[wsId] = { contacts: {}, outbound: {} };
    }
    return workspaces[wsId];
  };

  for (const conv of conversations) {
    const ws = ensureWs(conv.workspace);
    ws.contacts[conv.contact] = {
      inbound: [],
      assignee: conv.assignee ?? null,
    };
  }

  for (const msg of messages) {
    const ws = ensureWs(msg.workspace);
    if (msg.direction === 'inbound') {
      if (!ws.contacts[msg.contact]) {
        ws.contacts[msg.contact] = { inbound: [], assignee: null };
      }
      ws.contacts[msg.contact].inbound.push(msg._id);
    } else if (msg.direction === 'outbound') {
      const ref = msg.client_ref || msg._id;
      ws.outbound[ref] = msg.status || 'queued';
    }
  }

  res.status(200).json({ workspaces });
});

app.post('/__grader/reply', requireGrader, async (req, res) => {
  const { workspace, contact, text, client_ref } = req.body as {
    workspace?: string;
    contact?: string;
    text?: string;
    client_ref?: string;
  };

  if (!workspace || !contact || typeof text !== 'string' || !client_ref) {
    res.status(400).json({ error: 'Missing required fields' });
    return;
  }

  const result = await enqueueReply({ workspace, contact, text, client_ref });
  if (!result.ok) {
    res.status(404).json({ error: 'Unknown workspace' });
    return;
  }

  res.status(202).json({ ok: true, client_ref, status: result.message.status });
});

app.post('/__grader/claim', requireGrader, async (req, res) => {
  const { workspace, contact, agent } = req.body as {
    workspace?: string;
    contact?: string;
    agent?: string;
  };

  if (!workspace || !contact || !agent) {
    res.status(400).json({ error: 'Missing workspace, contact, or agent' });
    return;
  }

  if (!config.pigeon.apiKeys[workspace]) {
    res.status(404).json({ error: 'Unknown workspace' });
    return;
  }

  const result = await claimConversation({ workspace, contact, agent });
  res.status(result.status).json({
    ok: result.status === 200,
    assignee: result.conversation.assignee,
  });
});

// 4. Auth Endpoints
app.get('/auth/login', handleLogin);
app.get('/auth/callback', handleCallback);
app.post('/auth/logout', handleLogout);

function checkWorkspaceAccess(
  req: Request,
  res: Response,
  workspaceId: string
): UserSession | null {
  const user = (req as Request & { user: UserSession }).user;
  const member = user.workspaces.find((w) => w.id === workspaceId);
  if (!member) {
    res.status(403).json({ error: 'Forbidden: not a member of this workspace' });
    return null;
  }
  return user;
}

// 5. Protected Agent API
app.get('/api/me', requireAuth, (req, res) => {
  const user = (req as Request & { user: UserSession }).user;
  res.json({
    sub: user.sub,
    name: user.name,
    email: user.email,
    workspaces: user.workspaces,
  });
});

app.get('/api/conversations', requireAuth, async (req, res) => {
  const workspace = String(req.query.workspace || '');
  if (!workspace) {
    res.status(400).json({ error: 'Missing workspace query parameter' });
    return;
  }
  if (!checkWorkspaceAccess(req, res, workspace)) return;

  const limit = Math.min(100, Math.max(1, Number(req.query.limit || 50)));
  const offset = Math.max(0, Number(req.query.offset || 0));

  const db = await getDb();
  const [conversations, total] = await Promise.all([
    db
      .collection<ConversationDoc>('conversations')
      .find({ workspace })
      .sort({ last_activity: -1, _id: 1 })
      .skip(offset)
      .limit(limit)
      .toArray(),
    db.collection<ConversationDoc>('conversations').countDocuments({ workspace }),
  ]);

  res.json({ conversations, total, limit, offset });
});

app.get('/api/conversations/:contact/messages', requireAuth, async (req, res) => {
  const workspace = String(req.query.workspace || '');
  const contact = decodeURIComponent(req.params.contact);
  if (!workspace) {
    res.status(400).json({ error: 'Missing workspace' });
    return;
  }
  if (!checkWorkspaceAccess(req, res, workspace)) return;

  const db = await getDb();
  const [conversation, messages] = await Promise.all([
    db.collection<ConversationDoc>('conversations').findOne({ _id: `${workspace}:${contact}` }),
    db
      .collection<MessageDoc>('messages')
      .find({ workspace, contact })
      .sort({ occurred_at: 1, _id: 1 })
      .toArray(),
  ]);

  res.json({ conversation, messages });
});

app.post('/api/conversations/:contact/reply', requireAuth, async (req, res) => {
  const workspace = String(req.body.workspace || req.query.workspace || '');
  const contact = decodeURIComponent(req.params.contact);
  const text = typeof req.body.text === 'string' ? req.body.text.trim() : '';
  const client_ref =
    typeof req.body.client_ref === 'string' && req.body.client_ref
      ? req.body.client_ref
      : `msg_${crypto.randomUUID()}`;

  if (!workspace || !text) {
    res.status(400).json({ error: 'Missing workspace or text' });
    return;
  }
  const user = checkWorkspaceAccess(req, res, workspace);
  if (!user) return;

  const result = await enqueueReply({
    workspace,
    contact,
    text,
    client_ref,
    sender_sub: user.sub,
  });

  if (!result.ok) {
    res.status(404).json({ error: 'Unknown workspace' });
    return;
  }

  res.status(202).json({ ok: true, message: result.message });
});

app.post('/api/conversations/:contact/claim', requireAuth, async (req, res) => {
  const workspace = String(req.body.workspace || req.query.workspace || '');
  const contact = decodeURIComponent(req.params.contact);
  const unclaim = Boolean(req.body.unclaim);
  if (!workspace) {
    res.status(400).json({ error: 'Missing workspace' });
    return;
  }
  const user = checkWorkspaceAccess(req, res, workspace);
  if (!user) return;

  const result = await claimConversation({
    workspace,
    contact,
    agent: unclaim ? null : user.sub,
  });

  res.status(result.status).json({
    ok: result.status === 200,
    conversation: result.conversation,
  });
});

app.patch('/api/conversations/:contact/status', requireAuth, async (req, res) => {
  const workspace = String(req.body.workspace || req.query.workspace || '');
  const contact = decodeURIComponent(req.params.contact);
  const status = req.body.status === 'closed' ? 'closed' : 'open';
  if (!workspace) {
    res.status(400).json({ error: 'Missing workspace' });
    return;
  }
  if (!checkWorkspaceAccess(req, res, workspace)) return;

  const db = await getDb();
  const updated = await db.collection<ConversationDoc>('conversations').findOneAndUpdate(
    { _id: `${workspace}:${contact}` },
    { $set: { status } },
    { returnDocument: 'after' }
  );

  await publishWorkspaceEvent(workspace, {
    type: 'conversation.status',
    contact,
    conversation_status: status,
  });

  res.json({ ok: true, conversation: updated });
});

// End-to-end encrypted private notes (server stores opaque ciphertext + iv only)
app.get('/api/conversations/:contact/notes', requireAuth, async (req, res) => {
  const workspace = String(req.query.workspace || '');
  const contact = decodeURIComponent(req.params.contact);
  if (!workspace) {
    res.status(400).json({ error: 'Missing workspace' });
    return;
  }
  if (!checkWorkspaceAccess(req, res, workspace)) return;

  const db = await getDb();
  const notes = await db
    .collection<PrivateNoteDoc>('notes')
    .find({ workspace, contact })
    .sort({ created_at: 1 })
    .toArray();

  res.json({ notes });
});

app.post('/api/conversations/:contact/notes', requireAuth, async (req, res) => {
  const workspace = String(req.body.workspace || req.query.workspace || '');
  const contact = decodeURIComponent(req.params.contact);
  const { ciphertext, iv } = req.body as { ciphertext?: string; iv?: string };
  if (!workspace || !ciphertext || !iv) {
    res.status(400).json({ error: 'Missing workspace, ciphertext, or iv' });
    return;
  }
  const user = checkWorkspaceAccess(req, res, workspace);
  if (!user) return;

  const db = await getDb();
  const note: PrivateNoteDoc = {
    _id: `note_${crypto.randomUUID()}`,
    workspace,
    contact,
    author_sub: user.sub,
    ciphertext,
    iv,
    created_at: new Date(),
  };
  await db.collection<PrivateNoteDoc>('notes').insertOne(note);
  await publishWorkspaceEvent(workspace, {
    type: 'note.created',
    contact,
  });

  res.status(201).json({ ok: true, note });
});

// Serve built frontend if available (so :4000 also serves the React app)
const webDist = fileURLToPath(new URL('../../web/dist', import.meta.url));
if (fs.existsSync(webDist)) {
  app.use(express.static(webDist));
  app.get('*', (req, res, next) => {
    if (req.path.startsWith('/api/') || req.path.startsWith('/auth/') || req.path.startsWith('/__grader/')) {
      next();
      return;
    }
    res.sendFile(path.join(webDist, 'index.html'));
  });
}

const server = createServer(app);
attachWebSocketServer(server, resolveSessionFromRequest);

await getDb();
startOutboxWorker();

server.listen(config.port, () => {
  console.log(`server on http://localhost:${config.port}`);
});