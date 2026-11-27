import { MongoClient, type Db } from 'mongodb';
import { config } from './config.js';

export interface ProcessedEventDoc {
  _id: string; // Pigeon event id (evt_...)
  workspace: string;
  type: string;
  received_at: Date;
}

export interface ConversationDoc {
  _id: string; // `${workspace}:${contact}`
  workspace: string;
  contact: string;
  assignee: string | null;
  status: 'open' | 'closed';
  last_message_text: string;
  last_activity: Date;
  created_at: Date;
}

export interface MessageDoc {
  _id: string; // message_id for inbound (pmsg_...), client_ref for outbound
  workspace: string;
  contact: string;
  direction: 'inbound' | 'outbound';
  text: string;
  occurred_at: Date;
  created_at: Date;
  // Outbound-only fields
  client_ref?: string;
  pigeon_id?: string | null;
  status?: 'queued' | 'sent' | 'delivered' | 'failed';
  status_rank?: number;
  sender_sub?: string | null;
  locked_until?: Date;
  retry_count?: number;
}

export interface PrivateNoteDoc {
  _id: string;
  workspace: string;
  contact: string;
  author_sub: string;
  ciphertext: string; // base64 AES-GCM payload
  iv: string;         // base64 12-byte nonce
  created_at: Date;
}

let client: MongoClient | undefined;
let initialized = false;

export async function getDb(): Promise<Db> {
  if (!client) {
    client = new MongoClient(config.mongoUrl);
    await client.connect();
  }
  const db = client.db();
  if (!initialized) {
    initialized = true;
    await ensureIndexes(db);
  }
  return db;
}

export async function ensureIndexes(db: Db): Promise<void> {
  await Promise.all([
    db.collection<ConversationDoc>('conversations').createIndex({ workspace: 1, last_activity: -1 }),
    db.collection<MessageDoc>('messages').createIndex({ workspace: 1, contact: 1, occurred_at: 1, _id: 1 }),
    db.collection<MessageDoc>('messages').createIndex({ direction: 1, status: 1, locked_until: 1 }),
    db.collection<PrivateNoteDoc>('notes').createIndex({ workspace: 1, contact: 1, created_at: 1 }),
  ]);
}