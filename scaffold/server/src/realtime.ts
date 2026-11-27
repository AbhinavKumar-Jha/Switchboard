import { WebSocketServer, WebSocket } from 'ws';
import type { IncomingMessage, Server } from 'node:http';
import { Redis } from 'ioredis';
import { config } from './config.js';
import { getRedis } from './redis.js';

export interface RealtimeEvent {
  seq?: number;
  type: string;
  contact?: string;
  message_id?: string;
  client_ref?: string;
  status?: string;
  assignee?: string | null;
  text?: string;
  direction?: 'inbound' | 'outbound';
  occurred_at?: string;
  conversation_status?: 'open' | 'closed';
}

type SessionResolver = (req: IncomingMessage) => Promise<{ sub: string; workspaces: { id: string; role: string }[] } | null>;

const localClients = new Map<string, Set<WebSocket>>();
let subClient: Redis | undefined;

export async function publishWorkspaceEvent(workspace: string, event: Omit<RealtimeEvent, 'seq'>): Promise<RealtimeEvent> {
  const redis = getRedis();
  const seq = await redis.incr(`ws:${workspace}:seq`);
  const fullEvent: RealtimeEvent = { seq, ...event };
  const payload = JSON.stringify(fullEvent);

  const pipeline = redis.pipeline();
  pipeline.zadd(`ws:${workspace}:events`, seq, payload);
  // Keep the last 5,000 events per workspace for gap replay
  pipeline.zremrangebyrank(`ws:${workspace}:events`, 0, -5001);
  pipeline.publish(`ws:${workspace}:pubsub`, payload);
  await pipeline.exec();

  return fullEvent;
}

export async function getEventsAfter(workspace: string, afterSeq: number): Promise<string[]> {
  const redis = getRedis();
  return redis.zrangebyscore(`ws:${workspace}:events`, `(${afterSeq}`, '+inf');
}

export function attachWebSocketServer(server: Server, resolveSession: SessionResolver): void {
  const wss = new WebSocketServer({ noServer: true });

  // Dedicated Redis subscriber connection for cross-instance fanout
  subClient = new Redis(config.redisUrl, { maxRetriesPerRequest: null });
  subClient.psubscribe('ws:*:pubsub').catch((err) => {
    console.error('Redis psubscribe failed:', err);
  });

  subClient.on('pmessage', (_pattern, channel, message) => {
    // channel format: ws:<workspace>:pubsub
    const parts = channel.split(':');
    const workspace = parts[1];
    if (!workspace) return;
    const sockets = localClients.get(workspace);
    if (!sockets) return;
    for (const ws of sockets) {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(message);
      }
    }
  });

  server.on('upgrade', async (req, socket, head) => {
    try {
      const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
      if (url.pathname !== '/ws') {
        socket.write('HTTP/1.1 404 Not Found\r\n\r\n');
        socket.destroy();
        return;
      }

      const workspace = url.searchParams.get('workspace');
      if (!workspace) {
        socket.write('HTTP/1.1 400 Bad Request\r\n\r\n');
        socket.destroy();
        return;
      }

      const session = await resolveSession(req);
      if (!session) {
        socket.write('HTTP/1.1 401 Unauthorized\r\n\r\n');
        socket.destroy();
        return;
      }

      const isMember = session.workspaces.some((w) => w.id === workspace);
      if (!isMember) {
        socket.write('HTTP/1.1 403 Forbidden\r\n\r\n');
        socket.destroy();
        return;
      }

      const afterParam = url.searchParams.get('after');
      const afterSeq = afterParam !== null && afterParam !== '' ? Number(afterParam) : null;

      wss.handleUpgrade(req, socket, head, async (ws) => {
        let room = localClients.get(workspace);
        if (!room) {
          room = new Set();
          localClients.set(workspace, room);
        }

        // Buffer live pub/sub events while replaying history so nothing is missed or duplicated
        const sentSeqs = new Set<number>();
        const liveBuffer: string[] = [];
        let replaying = afterSeq !== null && !Number.isNaN(afterSeq);

        const proxyWs = new Proxy(ws, {
          get(target, prop) {
            if (prop === 'send') {
              return (data: string) => {
                if (replaying) {
                  liveBuffer.push(data);
                  return;
                }
                try {
                  const parsed = JSON.parse(data);
                  if (typeof parsed.seq === 'number') {
                    if (sentSeqs.has(parsed.seq)) return;
                    sentSeqs.add(parsed.seq);
                  }
                } catch {
                  // ignore parse error
                }
                if (target.readyState === WebSocket.OPEN) {
                  target.send(data);
                }
              };
            }
            const val = Reflect.get(target, prop);
            return typeof val === 'function' ? val.bind(target) : val;
          },
        });

        room.add(proxyWs);

        ws.on('close', () => {
          room?.delete(proxyWs);
        });

        if (replaying && afterSeq !== null) {
          try {
            const missed = await getEventsAfter(workspace, afterSeq);
            for (const raw of missed) {
              try {
                const parsed = JSON.parse(raw);
                if (typeof parsed.seq === 'number') {
                  sentSeqs.add(parsed.seq);
                }
              } catch {
                // ignore
              }
              if (ws.readyState === WebSocket.OPEN) {
                ws.send(raw);
              }
            }
          } catch (err) {
            console.error('WS gap replay error:', err);
          } finally {
            replaying = false;
            for (const buffered of liveBuffer) {
              proxyWs.send(buffered);
            }
            liveBuffer.length = 0;
          }
        }
      });
    } catch {
      socket.write('HTTP/1.1 500 Internal Server Error\r\n\r\n');
      socket.destroy();
    }
  });
}