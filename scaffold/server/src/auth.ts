import crypto from 'node:crypto';
import type { IncomingMessage } from 'node:http';
import type { Request, Response, NextFunction } from 'express';
import { config } from './config.js';
import { getRedis } from './redis.js';

export interface WorkspaceMembership {
  id: string;
  role: 'admin' | 'agent' | string;
}

export interface UserSession {
  sub: string;
  name?: string;
  email?: string;
  workspaces: WorkspaceMembership[];
}

interface OidcDiscovery {
  authorization_endpoint: string;
  token_endpoint: string;
  userinfo_endpoint?: string;
}

let cachedDiscovery: OidcDiscovery | null = null;

async function getDiscovery(): Promise<OidcDiscovery> {
  if (cachedDiscovery) return cachedDiscovery;
  const res = await fetch(`${config.oidc.issuer}/.well-known/openid-configuration`);
  if (!res.ok) {
    throw new Error(`OIDC discovery failed: ${res.status}`);
  }
  cachedDiscovery = (await res.json()) as OidcDiscovery;
  return cachedDiscovery;
}

function base64Url(buf: Buffer): string {
  return buf.toString('base64').replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

function decodeJwtPayload(token: string): Record<string, unknown> {
  const parts = token.split('.');
  if (parts.length < 2) return {};
  const payload = Buffer.from(parts[1], 'base64url').toString('utf8');
  return JSON.parse(payload) as Record<string, unknown>;
}

function parseCookies(cookieHeader?: string): Record<string, string> {
  const out: Record<string, string> = {};
  if (!cookieHeader) return out;
  for (const part of cookieHeader.split(';')) {
    const idx = part.indexOf('=');
    if (idx === -1) continue;
    const key = part.slice(0, idx).trim();
    const val = part.slice(idx + 1).trim();
    out[key] = decodeURIComponent(val);
  }
  return out;
}

export async function resolveSessionFromRequest(req: IncomingMessage): Promise<UserSession | null> {
  const cookies = parseCookies(req.headers.cookie);
  const sid = cookies['sb_session'];
  if (!sid) return null;
  const redis = getRedis();
  const raw = await redis.get(`session:${sid}`);
  if (!raw) return null;
  try {
    return JSON.parse(raw) as UserSession;
  } catch {
    return null;
  }
}

export async function handleLogin(req: Request, res: Response): Promise<void> {
  try {
    const discovery = await getDiscovery();
    const state = base64Url(crypto.randomBytes(24));
    const codeVerifier = base64Url(crypto.randomBytes(32));
    const codeChallenge = base64Url(crypto.createHash('sha256').update(codeVerifier).digest());

    // Remember where to redirect back after callback (either WEB_ORIGIN or same-origin)
    const returnTo = typeof req.query.return_to === 'string' ? req.query.return_to : '/';

    const redis = getRedis();
    await redis.set(
      `oidc:state:${state}`,
      JSON.stringify({ codeVerifier, returnTo }),
      'EX',
      600
    );

    const authUrl = new URL(discovery.authorization_endpoint);
    authUrl.searchParams.set('response_type', 'code');
    authUrl.searchParams.set('client_id', config.oidc.clientId);
    authUrl.searchParams.set('redirect_uri', config.oidc.redirectUri);
    authUrl.searchParams.set('scope', 'openid profile email');
    authUrl.searchParams.set('state', state);
    authUrl.searchParams.set('code_challenge', codeChallenge);
    authUrl.searchParams.set('code_challenge_method', 'S256');

    res.redirect(302, authUrl.toString());
  } catch (err) {
    console.error('Login redirect error:', err);
    res.status(500).json({ error: 'OIDC login failed' });
  }
}

export async function handleCallback(req: Request, res: Response): Promise<void> {
  try {
    const code = typeof req.query.code === 'string' ? req.query.code : '';
    const state = typeof req.query.state === 'string' ? req.query.state : '';
    if (!code || !state) {
      res.status(400).json({ error: 'Missing code or state' });
      return;
    }

    const redis = getRedis();
    const stateRaw = await redis.get(`oidc:state:${state}`);
    if (!stateRaw) {
      res.status(400).json({ error: 'Invalid or expired state' });
      return;
    }
    await redis.del(`oidc:state:${state}`);

    const { codeVerifier, returnTo } = JSON.parse(stateRaw) as {
      codeVerifier: string;
      returnTo: string;
    };

    const discovery = await getDiscovery();
    const body = new URLSearchParams({
      grant_type: 'authorization_code',
      code,
      redirect_uri: config.oidc.redirectUri,
      client_id: config.oidc.clientId,
      client_secret: config.oidc.clientSecret,
      code_verifier: codeVerifier,
    });

    const tokenRes = await fetch(discovery.token_endpoint, {
      method: 'POST',
      headers: { 'content-type': 'application/x-www-form-urlencoded' },
      body: body.toString(),
    });

    if (!tokenRes.ok) {
      const errText = await tokenRes.text();
      res.status(401).json({ error: 'Token exchange failed', detail: errText });
      return;
    }

    const tokens = (await tokenRes.json()) as {
      id_token?: string;
      access_token?: string;
    };

    let claims: Record<string, unknown> = {};
    if (tokens.id_token) {
      claims = decodeJwtPayload(tokens.id_token);
    }
    if ((!claims.workspaces || !claims.sub) && discovery.userinfo_endpoint && tokens.access_token) {
      const uiRes = await fetch(discovery.userinfo_endpoint, {
        headers: { authorization: `Bearer ${tokens.access_token}` },
      });
      if (uiRes.ok) {
        claims = { ...claims, ...((await uiRes.json()) as Record<string, unknown>) };
      }
    }

    const sub = String(claims.sub || '');
    if (!sub) {
      res.status(401).json({ error: 'No sub claim in token' });
      return;
    }

    const rawWorkspaces = Array.isArray(claims.workspaces) ? claims.workspaces : [];
    const workspaces: WorkspaceMembership[] = rawWorkspaces
      .filter((w): w is Record<string, unknown> => typeof w === 'object' && w !== null)
      .map((w) => ({
        id: String(w.id || w.workspace || ''),
        role: String(w.role || 'agent'),
      }))
      .filter((w) => w.id.length > 0);

    const session: UserSession = {
      sub,
      name: typeof claims.name === 'string' ? claims.name : undefined,
      email: typeof claims.email === 'string' ? claims.email : undefined,
      workspaces,
    };

    const sid = base64Url(crypto.randomBytes(24));
    await redis.set(`session:${sid}`, JSON.stringify(session), 'EX', 86400);

    res.cookie('sb_session', sid, {
      httpOnly: true,
      sameSite: 'lax',
      path: '/',
      maxAge: 86400 * 1000,
    });

    // If user came from Vite dev server (:5173) or has a specific returnTo, honor it safely
    const origin = req.headers.origin;
    if (returnTo.startsWith('http://localhost:')) {
      res.redirect(302, returnTo);
    } else if (origin && origin === config.webOrigin) {
      res.redirect(302, `${config.webOrigin}${returnTo}`);
    } else {
      res.redirect(302, returnTo || '/');
    }
  } catch (err) {
    console.error('OIDC callback error:', err);
    res.status(500).json({ error: 'OIDC callback failed' });
  }
}

export async function handleLogout(req: Request, res: Response): Promise<void> {
  const cookies = parseCookies(req.headers.cookie);
  const sid = cookies['sb_session'];
  if (sid) {
    const redis = getRedis();
    await redis.del(`session:${sid}`);
  }
  res.clearCookie('sb_session', { path: '/' });
  res.json({ ok: true });
}

export async function requireAuth(req: Request, res: Response, next: NextFunction): Promise<void> {
  const session = await resolveSessionFromRequest(req);
  if (!session) {
    res.status(401).json({ error: 'Unauthorized' });
    return;
  }
  (req as Request & { user: UserSession }).user = session;
  next();
}