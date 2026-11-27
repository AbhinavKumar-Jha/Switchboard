import { config } from './config.js';
import { getDb, type ConversationDoc, type MessageDoc } from './db.js';
import { getRedis } from './redis.js';
import { publishWorkspaceEvent } from './realtime.js';

export const STATUS_RANK: Record<string, number> = {
  queued: 0,
  sent: 1,
  delivered: 2,
  failed: 3,
};

// Atomic token bucket in Redis: capacity 8, refill 4 tokens/sec per workspace
const TOKEN_BUCKET_LUA = `
local key = KEYS[1]
local now = tonumber(ARGV[1])
local capacity = 8
local rate = 4.0

local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])

if tokens == nil or ts == nil then
  tokens = capacity
  ts = now
else
  local elapsed = math.max(0, (now - ts) / 1000.0)
  tokens = math.min(capacity, tokens + elapsed * rate)
  ts = now
end

if tokens >= 1.0 then
  tokens = tokens - 1.0
  redis.call('HMSET', key, 'tokens', tokens, 'ts', ts)
  redis.call('PEXPIRE', key, 10000)
  return 0
else
  local waitMs = math.ceil((1.0 - tokens) / rate * 1000.0)
  return waitMs
end
`;

async function acquireSendSlot(workspace: string): Promise<number> {
  const redis = getRedis();
  const cooldownKey = `pigeon:cooldown:${workspace}`;
  const pttl = await redis.pttl(cooldownKey);
  if (pttl > 0) {
    return pttl;
  }
  const waitMs = (await redis.eval(
    TOKEN_BUCKET_LUA,
    1,
    `pigeon:ratelimit:${workspace}`,
    Date.now().toString()
  )) as number;
  return waitMs;
}

export async function enqueueReply(params: {
  workspace: string;
  contact: string;
  text: string;
  client_ref: string;
  sender_sub?: string | null;
}): Promise<{ ok: true; message: MessageDoc } | { ok: false; reason: 'unknown_workspace' }> {
  const { workspace, contact, text, client_ref, sender_sub = null } = params;

  if (!config.pigeon.apiKeys[workspace]) {
    return { ok: false, reason: 'unknown_workspace' };
  }

  const db = await getDb();
  const now = new Date();
  const convId = `${workspace}:${contact}`;

  // Ensure conversation exists (or reopen if closed)
  await db.collection<ConversationDoc>('conversations').updateOne(
    { _id: convId },
    {
      $setOnInsert: {
        workspace,
        contact,
        assignee: null,
        created_at: now,
      },
      $set: {
        status: 'open',
        last_message_text: text,
        last_activity: now,
      },
    },
    { upsert: true }
  );

  // Atomically insert outbound message if client_ref does not exist yet
  const newDoc: MessageDoc = {
    _id: client_ref,
    client_ref,
    workspace,
    contact,
    direction: 'outbound',
    text,
    occurred_at: now,
    created_at: now,
    pigeon_id: null,
    status: 'queued',
    status_rank: STATUS_RANK.queued,
    sender_sub,
    locked_until: new Date(0),
    retry_count: 0,
  };

  const result = await db.collection<MessageDoc>('messages').findOneAndUpdate(
    { _id: client_ref },
    { $setOnInsert: newDoc },
    { upsert: true, returnDocument: 'after' }
  );

  const saved = result!;
  if (saved.created_at.getTime() === now.getTime()) {
    await publishWorkspaceEvent(workspace, {
      type: 'message.status',
      contact,
      client_ref,
      status: 'queued',
      text,
      direction: 'outbound',
      occurred_at: now.toISOString(),
    });
    // Kick worker immediately
    setImmediate(() => void processOneOutboxItem());
  }

  return { ok: true, message: saved };
}

async function processOneOutboxItem(): Promise<boolean> {
  const db = await getDb();
  const now = new Date();
  // 10s lease: if this process is killed with kill -9, another worker recovers within 10s
  const leaseUntil = new Date(now.getTime() + 10_000);

  const msg = await db.collection<MessageDoc>('messages').findOneAndUpdate(
    {
      direction: 'outbound',
      status: 'queued',
      locked_until: { $lte: now },
    },
    {
      $set: { locked_until: leaseUntil },
      $inc: { retry_count: 1 },
    },
    {
      sort: { created_at: 1 },
      returnDocument: 'after',
    }
  );

  if (!msg) return false;

  const apiKey = config.pigeon.apiKeys[msg.workspace];
  if (!apiKey) {
    await db.collection<MessageDoc>('messages').updateOne(
      { _id: msg._id },
      { $set: { status: 'failed', status_rank: STATUS_RANK.failed } }
    );
    return true;
  }

  const waitMs = await acquireSendSlot(msg.workspace);
  if (waitMs > 0) {
    // Release lock until rate-limit slot is ready
    await db.collection<MessageDoc>('messages').updateOne(
      { _id: msg._id, status: 'queued' },
      { $set: { locked_until: new Date(Date.now() + waitMs) } }
    );
    return false;
  }

  // Extend lease to 20s before calling Pigeon (Pigeon sometimes takes 12s to respond)
  await db.collection<MessageDoc>('messages').updateOne(
    { _id: msg._id, status: 'queued' },
    { $set: { locked_until: new Date(Date.now() + 20_000) } }
  );

  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 15_000);

  try {
    const res = await fetch(`${config.pigeon.url}/v1/messages`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${apiKey}`,
        'idempotency-key': msg.client_ref || msg._id,
      },
      body: JSON.stringify({
        to: msg.contact,
        text: msg.text,
        client_ref: msg.client_ref || msg._id,
      }),
      signal: controller.signal,
    });

    if (res.status === 429) {
      const retryAfterSec = Number(res.headers.get('retry-after') || '1');
      const backoffMs = Math.max(250, (Number.isNaN(retryAfterSec) ? 1 : retryAfterSec) * 1000);
      const redis = getRedis();
      await redis.set(`pigeon:cooldown:${msg.workspace}`, '1', 'PX', backoffMs);
      await db.collection<MessageDoc>('messages').updateOne(
        { _id: msg._id, status: 'queued' },
        { $set: { locked_until: new Date(Date.now() + backoffMs) } }
      );
      return false;
    }

    if (res.status >= 500) {
      // Pigeon is down; retry shortly
      await db.collection<MessageDoc>('messages').updateOne(
        { _id: msg._id, status: 'queued' },
        { $set: { locked_until: new Date(Date.now() + 1000) } }
      );
      return false;
    }

    if (res.ok) {
      const body = (await res.json()) as { id?: string; status?: string };
      // Only promote from queued -> sent if a webhook hasn't already promoted it to sent/delivered/failed
      const updated = await db.collection<MessageDoc>('messages').findOneAndUpdate(
        { _id: msg._id, status_rank: { $lt: STATUS_RANK.sent } },
        {
          $set: {
            pigeon_id: body.id ?? null,
            status: 'sent',
            status_rank: STATUS_RANK.sent,
          },
        },
        { returnDocument: 'after' }
      );

      if (updated) {
        await publishWorkspaceEvent(msg.workspace, {
          type: 'message.status',
          contact: msg.contact,
          client_ref: msg.client_ref || msg._id,
          message_id: body.id,
          status: 'sent',
        });
      } else if (body.id) {
        // Webhook arrived first; still attach pigeon_id if missing
        await db.collection<MessageDoc>('messages').updateOne(
          { _id: msg._id, pigeon_id: null },
          { $set: { pigeon_id: body.id } }
        );
      }
      return true;
    }

    // 4xx permanent rejection
    const failed = await db.collection<MessageDoc>('messages').findOneAndUpdate(
      { _id: msg._id, status_rank: { $lt: STATUS_RANK.failed } },
      { $set: { status: 'failed', status_rank: STATUS_RANK.failed } },
      { returnDocument: 'after' }
    );
    if (failed) {
      await publishWorkspaceEvent(msg.workspace, {
        type: 'message.status',
        contact: msg.contact,
        client_ref: msg.client_ref || msg._id,
        status: 'failed',
      });
    }
    return true;
  } catch {
    // Network error or 15s timeout: release lease immediately so it retries with the same Idempotency-Key
    await db.collection<MessageDoc>('messages').updateOne(
      { _id: msg._id, status: 'queued' },
      { $set: { locked_until: new Date(Date.now() + 500) } }
    );
    return false;
  } finally {
    clearTimeout(timeout);
  }
}

let workerTimer: NodeJS.Timeout | undefined;

export function startOutboxWorker(): void {
  if (workerTimer) return;
  const tick = async () => {
    try {
      // Drain up to 4 ready messages per tick concurrently
      await Promise.all([
        processOneOutboxItem(),
        processOneOutboxItem(),
        processOneOutboxItem(),
        processOneOutboxItem(),
      ]);
    } catch (err) {
      console.error('Outbox tick error:', err);
    } finally {
      workerTimer = setTimeout(tick, 200);
    }
  };
  workerTimer = setTimeout(tick, 100);
}