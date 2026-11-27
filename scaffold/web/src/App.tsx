import { useCallback, useEffect, useRef, useState } from 'react';
import { decryptNote, encryptNote } from './crypto';

interface WorkspaceRole {
  id: string;
  role: string;
}

interface UserMe {
  sub: string;
  name?: string;
  email?: string;
  workspaces: WorkspaceRole[];
}

interface Conversation {
  _id: string;
  workspace: string;
  contact: string;
  assignee: string | null;
  status: 'open' | 'closed';
  last_message_text: string;
  last_activity: string;
}

interface Message {
  _id: string;
  workspace: string;
  contact: string;
  direction: 'inbound' | 'outbound';
  text: string;
  occurred_at: string;
  client_ref?: string;
  status?: 'queued' | 'sent' | 'delivered' | 'failed';
  sender_sub?: string | null;
}

interface PrivateNote {
  _id: string;
  workspace: string;
  contact: string;
  author_sub: string;
  ciphertext: string;
  iv: string;
  created_at: string;
}

const PAGE_SIZE = 20;

export function App() {
  const [user, setUser] = useState<UserMe | null | undefined>(undefined);
  const [activeWs, setActiveWs] = useState<string>('');
  const [conversations, setConversations] = useState<Conversation[]>([]);
  const [totalConvs, setTotalConvs] = useState(0);
  const [offset, setOffset] = useState(0);
  const [selectedContact, setSelectedContact] = useState<string | null>(null);
  const [messages, setMessages] = useState<Message[]>([]);
  const [notes, setNotes] = useState<PrivateNote[]>([]);
  const [decryptedNotes, setDecryptedNotes] = useState<Record<string, string | null>>({});
  const [passphrase, setPassphrase] = useState<string>('');
  const [replyText, setReplyText] = useState('');
  const [noteText, setNoteText] = useState('');
  const [sending, setSending] = useState(false);
  const [wsConnected, setWsConnected] = useState(false);
  const [errorBanner, setErrorBanner] = useState<string | null>(null);

  const lastSeqRef = useRef<number | null>(null);
  const selectedContactRef = useRef<string | null>(null);
  selectedContactRef.current = selectedContact;
  const messagesEndRef = useRef<HTMLDivElement | null>(null);

  // Load current user session
  useEffect(() => {
    fetch('/api/me', { credentials: 'include' })
      .then(async (res) => {
        if (!res.ok) {
          setUser(null);
          return;
        }
        const data = (await res.json()) as UserMe;
        setUser(data);
        if (data.workspaces.length > 0) {
          setActiveWs(data.workspaces[0].id);
        }
      })
      .catch(() => setUser(null));
  }, []);

  // Load saved workspace E2EE passphrase from localStorage
  useEffect(() => {
    if (!activeWs) return;
    const saved = localStorage.getItem(`sb_e2ee_key:${activeWs}`) || '';
    setPassphrase(saved);
  }, [activeWs]);

  const handlePassphraseChange = (val: string) => {
    setPassphrase(val);
    if (activeWs) {
      localStorage.setItem(`sb_e2ee_key:${activeWs}`, val);
    }
  };

  // Fetch paginated conversations
  const loadConversations = useCallback(async () => {
    if (!activeWs) return;
    const res = await fetch(
      `/api/conversations?workspace=${encodeURIComponent(activeWs)}&limit=${PAGE_SIZE}&offset=${offset}`,
      { credentials: 'include' }
    );
    if (res.ok) {
      const data = (await res.json()) as { conversations: Conversation[]; total: number };
      setConversations(data.conversations);
      setTotalConvs(data.total);
    }
  }, [activeWs, offset]);

  useEffect(() => {
    void loadConversations();
  }, [loadConversations]);

  // Fetch messages + encrypted notes for active contact
  const loadThread = useCallback(async () => {
    if (!activeWs || !selectedContact) {
      setMessages([]);
      setNotes([]);
      return;
    }
    const [msgRes, noteRes] = await Promise.all([
      fetch(
        `/api/conversations/${encodeURIComponent(selectedContact)}/messages?workspace=${encodeURIComponent(activeWs)}`,
        { credentials: 'include' }
      ),
      fetch(
        `/api/conversations/${encodeURIComponent(selectedContact)}/notes?workspace=${encodeURIComponent(activeWs)}`,
        { credentials: 'include' }
      ),
    ]);

    if (msgRes.ok) {
      const data = (await msgRes.json()) as { conversation: Conversation | null; messages: Message[] };
      setMessages(data.messages);
      if (data.conversation) {
        setConversations((prev) =>
          prev.map((c) => (c.contact === data.conversation!.contact ? data.conversation! : c))
        );
      }
    }
    if (noteRes.ok) {
      const data = (await noteRes.json()) as { notes: PrivateNote[] };
      setNotes(data.notes);
    }
  }, [activeWs, selectedContact]);

  useEffect(() => {
    void loadThread();
  }, [loadThread]);

  // Decrypt notes locally whenever notes or passphrase change
  useEffect(() => {
    let cancelled = false;
    async function run() {
      if (!activeWs || !passphrase) {
        setDecryptedNotes({});
        return;
      }
      const next: Record<string, string | null> = {};
      for (const n of notes) {
        next[n._id] = await decryptNote(activeWs, passphrase, n.ciphertext, n.iv);
      }
      if (!cancelled) setDecryptedNotes(next);
    }
    void run();
    return () => {
      cancelled = true;
    };
  }, [notes, passphrase, activeWs]);

  // Auto-scroll messages
  useEffect(() => {
    messagesEndRef.current?.scrollIntoView({ behavior: 'smooth' });
  }, [messages.length]);

  // Live WebSocket with automatic reconnect & seq gap replay
  useEffect(() => {
    if (!activeWs || !user) return;
    lastSeqRef.current = null;
    let closedByCleanup = false;
    let ws: WebSocket | null = null;
    let reconnectTimer: number | undefined;

    const connect = () => {
      if (closedByCleanup) return;
      const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
      const afterQuery = lastSeqRef.current !== null ? `&after=${lastSeqRef.current}` : '';
      const url = `${proto}//${window.location.host}/ws?workspace=${encodeURIComponent(activeWs)}${afterQuery}`;

      ws = new WebSocket(url);

      ws.onopen = () => {
        setWsConnected(true);
      };

      ws.onmessage = (evt) => {
        try {
          const frame = JSON.parse(String(evt.data)) as {
            seq?: number;
            type: string;
            contact?: string;
            message_id?: string;
            client_ref?: string;
            status?: Message['status'];
            assignee?: string | null;
            text?: string;
            direction?: 'inbound' | 'outbound';
            occurred_at?: string;
            conversation_status?: 'open' | 'closed';
          };

          if (typeof frame.seq === 'number') {
            if (lastSeqRef.current !== null && frame.seq <= lastSeqRef.current) {
              return;
            }
            lastSeqRef.current = frame.seq;
          }

          if (frame.type === 'message.inbound' && frame.contact && frame.message_id) {
            void loadConversations();
            if (selectedContactRef.current === frame.contact) {
              setMessages((prev) => {
                if (prev.some((m) => m._id === frame.message_id)) return prev;
                const next: Message[] = [
                  ...prev,
                  {
                    _id: frame.message_id!,
                    workspace: activeWs,
                    contact: frame.contact!,
                    direction: 'inbound',
                    text: frame.text || '',
                    occurred_at: frame.occurred_at || new Date().toISOString(),
                  },
                ];
                return next.sort(
                  (a, b) => new Date(a.occurred_at).getTime() - new Date(b.occurred_at).getTime()
                );
              });
            }
          } else if (frame.type === 'message.status' && frame.client_ref && frame.status) {
            void loadConversations();
            if (selectedContactRef.current === frame.contact) {
              setMessages((prev) => {
                const exists = prev.some(
                  (m) => m._id === frame.client_ref || m.client_ref === frame.client_ref
                );
                if (!exists && frame.text) {
                  return [
                    ...prev,
                    {
                      _id: frame.client_ref!,
                      client_ref: frame.client_ref,
                      workspace: activeWs,
                      contact: frame.contact!,
                      direction: 'outbound',
                      text: frame.text,
                      occurred_at: frame.occurred_at || new Date().toISOString(),
                      status: frame.status,
                    },
                  ];
                }
                return prev.map((m) =>
                  m._id === frame.client_ref || m.client_ref === frame.client_ref
                    ? { ...m, status: frame.status }
                    : m
                );
              });
            }
          } else if (frame.type === 'conversation.assigned' && frame.contact) {
            setConversations((prev) =>
              prev.map((c) =>
                c.contact === frame.contact ? { ...c, assignee: frame.assignee ?? null } : c
              )
            );
          } else if (frame.type === 'conversation.status' && frame.contact && frame.conversation_status) {
            setConversations((prev) =>
              prev.map((c) =>
                c.contact === frame.contact ? { ...c, status: frame.conversation_status! } : c
              )
            );
          } else if (frame.type === 'note.created' && frame.contact) {
            if (selectedContactRef.current === frame.contact) {
              void loadThread();
            }
          }
        } catch {
          // ignore malformed frame
        }
      };

      ws.onclose = () => {
        setWsConnected(false);
        if (!closedByCleanup) {
          reconnectTimer = window.setTimeout(connect, 1000);
        }
      };
    };

    connect();

    return () => {
      closedByCleanup = true;
      if (reconnectTimer) clearTimeout(reconnectTimer);
      ws?.close();
    };
  }, [activeWs, user, loadConversations, loadThread]);

  const handleSendReply = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!activeWs || !selectedContact || !replyText.trim() || sending) return;
    setSending(true);
    setErrorBanner(null);

    const clientRef = `ui_${crypto.randomUUID()}`;
    const text = replyText.trim();
    setReplyText('');

    try {
      const res = await fetch(
        `/api/conversations/${encodeURIComponent(selectedContact)}/reply`,
        {
          method: 'POST',
          credentials: 'include',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ workspace: activeWs, text, client_ref: clientRef }),
        }
      );
      if (!res.ok) {
        setErrorBanner(`Reply failed (${res.status})`);
      } else {
        const data = (await res.json()) as { message: Message };
        setMessages((prev) =>
          prev.some((m) => m._id === data.message._id) ? prev : [...prev, data.message]
        );
        void loadConversations();
      }
    } catch {
      setErrorBanner('Network error while sending reply');
    } finally {
      setSending(false);
    }
  };

  const handleClaimToggle = async (unclaim: boolean) => {
    if (!activeWs || !selectedContact) return;
    setErrorBanner(null);
    const res = await fetch(
      `/api/conversations/${encodeURIComponent(selectedContact)}/claim`,
      {
        method: 'POST',
        credentials: 'include',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ workspace: activeWs, unclaim }),
      }
    );
    if (res.status === 409) {
      setErrorBanner('Another agent already claimed this conversation.');
    }
    void loadConversations();
  };

  const handleStatusToggle = async (nextStatus: 'open' | 'closed') => {
    if (!activeWs || !selectedContact) return;
    await fetch(
      `/api/conversations/${encodeURIComponent(selectedContact)}/status`,
      {
        method: 'PATCH',
        credentials: 'include',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ workspace: activeWs, status: nextStatus }),
      }
    );
    void loadConversations();
  };

  const handleAddNote = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!activeWs || !selectedContact || !noteText.trim()) return;
    if (!passphrase) {
      setErrorBanner('Enter a workspace E2EE passphrase first so the note is encrypted before leaving your browser.');
      return;
    }
    setErrorBanner(null);
    const { ciphertext, iv } = await encryptNote(activeWs, passphrase, noteText.trim());
    setNoteText('');

    const res = await fetch(
      `/api/conversations/${encodeURIComponent(selectedContact)}/notes`,
      {
        method: 'POST',
        credentials: 'include',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ workspace: activeWs, ciphertext, iv }),
      }
    );
    if (res.ok) {
      void loadThread();
    }
  };

  const handleLogout = async () => {
    await fetch('/auth/logout', { method: 'POST', credentials: 'include' });
    setUser(null);
    setConversations([]);
    setSelectedContact(null);
  };

  if (user === undefined) {
    return (
      <div style={styles.centerBox}>
        <p>Loading Switchboard…</p>
      </div>
    );
  }

  if (!user) {
    const returnTo = encodeURIComponent(window.location.href);
    return (
      <div style={styles.centerBox}>
        <div style={styles.loginCard}>
          <h1 style={{ margin: '0 0 8px', fontSize: 28 }}>Switchboard</h1>
          <p style={{ margin: '0 0 24px', color: '#94a3b8' }}>
            Shared customer messaging inbox for support teams.
          </p>
          <a href={`/auth/login?return_to=${returnTo}`} style={styles.primaryBtn}>
            Sign in with Workspace SSO
          </a>
        </div>
      </div>
    );
  }

  const activeConversation = conversations.find((c) => c.contact === selectedContact) || null;
  const activeMembership = user.workspaces.find((w) => w.id === activeWs);

  return (
    <div style={styles.shell}>
      {/* Top Bar */}
      <header style={styles.topbar}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 14 }}>
          <strong style={{ fontSize: 17, letterSpacing: 0.3 }}>Switchboard</strong>
          <select
            value={activeWs}
            onChange={(e) => {
              setActiveWs(e.target.value);
              setSelectedContact(null);
              setOffset(0);
            }}
            style={styles.select}
          >
            {user.workspaces.map((w) => (
              <option key={w.id} value={w.id}>
                {w.id} ({w.role})
              </option>
            ))}
          </select>
          <span
            style={{
              ...styles.pill,
              background: wsConnected ? '#064e3b' : '#7f1d1d',
              color: wsConnected ? '#6ee7b7' : '#fca5a5',
            }}
          >
            {wsConnected ? 'Live' : 'Reconnecting'}
          </span>
        </div>

        <div style={{ display: 'flex', alignItems: 'center', gap: 12 }}>
          <span style={{ fontSize: 13, color: '#94a3b8' }}>
            {user.name || user.sub} · {activeMembership?.role || 'agent'}
          </span>
          <button onClick={handleLogout} style={styles.ghostBtn}>
            Sign out
          </button>
        </div>
      </header>

      {errorBanner && (
        <div style={styles.errorBanner}>
          <span>{errorBanner}</span>
          <button onClick={() => setErrorBanner(null)} style={styles.ghostBtn}>
            Dismiss
          </button>
        </div>
      )}

      {/* Main 3-Column Workspace */}
      <div style={styles.mainGrid}>
        {/* Left: Inbox List */}
        <aside style={styles.sidebar}>
          <div style={styles.paneHeader}>
            <span>Inbox ({totalConvs})</span>
            <button onClick={() => void loadConversations()} style={styles.ghostBtn}>
              Refresh
            </button>
          </div>

          <div style={styles.scrollList}>
            {conversations.length === 0 ? (
              <p style={{ padding: 16, color: '#64748b', fontSize: 14 }}>
                No conversations in {activeWs} yet.
              </p>
            ) : (
              conversations.map((c) => {
                const isSelected = c.contact === selectedContact;
                return (
                  <button
                    key={c._id}
                    onClick={() => setSelectedContact(c.contact)}
                    style={{
                      ...styles.convItem,
                      background: isSelected ? '#1e293b' : 'transparent',
                      borderLeft: isSelected ? '3px solid #38bdf8' : '3px solid transparent',
                    }}
                  >
                    <div style={{ display: 'flex', justifyContent: 'space-between', gap: 8 }}>
                      <strong style={{ fontSize: 14 }}>{c.contact}</strong>
                      <span
                        style={{
                          ...styles.badge,
                          background: c.status === 'open' ? '#172554' : '#1e293b',
                          color: c.status === 'open' ? '#7dd3fc' : '#94a3b8',
                        }}
                      >
                        {c.status}
                      </span>
                    </div>
                    <div style={styles.previewText}>
                      {c.last_message_text || '(no messages yet)'}
                    </div>
                    <div style={styles.metaRow}>
                      <span>
                        {c.assignee
                          ? c.assignee === user.sub
                            ? 'Assigned to you'
                            : `Holder: ${c.assignee}`
                          : 'Unassigned'}
                      </span>
                      <span>
                        {c.last_activity
                          ? new Date(c.last_activity).toLocaleTimeString([], {
                              hour: '2-digit',
                              minute: '2-digit',
                            })
                          : ''}
                      </span>
                    </div>
                  </button>
                );
              })
            )}
          </div>

          {/* Pagination */}
          {totalConvs > PAGE_SIZE && (
            <div style={styles.pagination}>
              <button
                disabled={offset === 0}
                onClick={() => setOffset((o) => Math.max(0, o - PAGE_SIZE))}
                style={styles.ghostBtn}
              >
                Prev
              </button>
              <span style={{ fontSize: 12, color: '#94a3b8' }}>
                {offset + 1}–{Math.min(totalConvs, offset + PAGE_SIZE)} of {totalConvs}
              </span>
              <button
                disabled={offset + PAGE_SIZE >= totalConvs}
                onClick={() => setOffset((o) => o + PAGE_SIZE)}
                style={styles.ghostBtn}
              >
                Next
              </button>
            </div>
          )}
        </aside>

        {/* Center: Message Thread */}
        <section style={styles.threadPane}>
          {!selectedContact ? (
            <div style={styles.emptyState}>Select a conversation from the inbox</div>
          ) : (
            <>
              <div style={styles.paneHeader}>
                <div>
                  <strong style={{ fontSize: 16 }}>{selectedContact}</strong>
                  <span style={{ marginLeft: 10, fontSize: 12, color: '#94a3b8' }}>
                    {activeConversation?.assignee
                      ? `Claimed by ${activeConversation.assignee}`
                      : 'Unclaimed'}
                  </span>
                </div>

                <div style={{ display: 'flex', gap: 8 }}>
                  {activeConversation?.assignee === user.sub ? (
                    <button onClick={() => void handleClaimToggle(true)} style={styles.ghostBtn}>
                      Release
                    </button>
                  ) : (
                    <button
                      onClick={() => void handleClaimToggle(false)}
                      disabled={Boolean(activeConversation?.assignee)}
                      style={styles.secondaryBtn}
                    >
                      {activeConversation?.assignee ? 'Locked' : 'Claim'}
                    </button>
                  )}

                  {activeConversation?.status === 'closed' ? (
                    <button onClick={() => void handleStatusToggle('open')} style={styles.ghostBtn}>
                      Reopen
                    </button>
                  ) : (
                    <button onClick={() => void handleStatusToggle('closed')} style={styles.ghostBtn}>
                      Close
                    </button>
                  )}
                </div>
              </div>

              <div style={styles.messagesScroll}>
                {messages.map((m) => {
                  const isOut = m.direction === 'outbound';
                  return (
                    <div
                      key={m._id}
                      style={{
                        display: 'flex',
                        flexDirection: 'column',
                        alignItems: isOut ? 'flex-end' : 'flex-start',
                        marginBottom: 12,
                      }}
                    >
                      <div
                        style={{
                          ...styles.bubble,
                          background: isOut ? '#0284c7' : '#1e293b',
                          color: '#f8fafc',
                        }}
                      >
                        <div style={{ whiteSpace: 'pre-wrap', fontSize: 14 }}>{m.text}</div>
                      </div>
                      <div style={{ fontSize: 11, color: '#94a3b8', marginTop: 3 }}>
                        {new Date(m.occurred_at).toLocaleTimeString([], {
                          hour: '2-digit',
                          minute: '2-digit',
                          second: '2-digit',
                        })}
                        {isOut && m.status ? ` · ${m.status}` : ''}
                      </div>
                    </div>
                  );
                })}
                <div ref={messagesEndRef} />
              </div>

              <form onSubmit={handleSendReply} style={styles.composer}>
                <input
                  type="text"
                  value={replyText}
                  onChange={(e) => setReplyText(e.target.value)}
                  placeholder={`Reply to ${selectedContact}…`}
                  style={styles.input}
                />
                <button type="submit" disabled={sending || !replyText.trim()} style={styles.primaryBtn}>
                  Send
                </button>
              </form>
            </>
          )}
        </section>

        {/* Right: E2E Encrypted Internal Notes */}
        <aside style={styles.notesPane}>
          <div style={styles.paneHeader}>
            <span>Encrypted Notes (E2EE)</span>
          </div>

          <div style={{ padding: 12, borderBottom: '1px solid #1e293b' }}>
            <label style={{ display: 'block', fontSize: 11, color: '#94a3b8', marginBottom: 4 }}>
              Workspace Secret Key (never sent to server)
            </label>
            <input
              type="password"
              value={passphrase}
              onChange={(e) => handlePassphraseChange(e.target.value)}
              placeholder="Enter shared team key…"
              style={{ ...styles.input, width: '100%', boxSizing: 'border-box' }}
            />
          </div>

          {!selectedContact ? (
            <div style={styles.emptyState}>Open a thread to view private notes</div>
          ) : (
            <>
              <div style={styles.scrollList}>
                {notes.length === 0 ? (
                  <p style={{ padding: 14, color: '#64748b', fontSize: 13 }}>
                    No private notes on this thread yet.
                  </p>
                ) : (
                  notes.map((n) => {
                    const plain = decryptedNotes[n._id];
                    return (
                      <div key={n._id} style={styles.noteCard}>
                        <div style={{ fontSize: 11, color: '#94a3b8', marginBottom: 4 }}>
                          {n.author_sub} ·{' '}
                          {new Date(n.created_at).toLocaleTimeString([], {
                            hour: '2-digit',
                            minute: '2-digit',
                          })}
                        </div>
                        {plain ? (
                          <div style={{ fontSize: 13, color: '#f1f5f9', whiteSpace: 'pre-wrap' }}>
                            {plain}
                          </div>
                        ) : (
                          <div style={{ fontSize: 12, color: '#fbbf24', fontFamily: 'monospace' }}>
                            [Ciphertext: {n.ciphertext.slice(0, 22)}…]
                          </div>
                        )}
                      </div>
                    );
                  })
                )}
              </div>

              <form onSubmit={handleAddNote} style={styles.composer}>
                <input
                  type="text"
                  value={noteText}
                  onChange={(e) => setNoteText(e.target.value)}
                  placeholder="Add encrypted team note…"
                  style={styles.input}
                />
                <button type="submit" disabled={!noteText.trim()} style={styles.secondaryBtn}>
                  Save
                </button>
              </form>
            </>
          )}
        </aside>
      </div>
    </div>
  );
}

const styles: Record<string, React.CSSProperties> = {
  shell: {
    display: 'flex',
    flexDirection: 'column',
    height: '100vh',
    background: '#0f172a',
    color: '#f8fafc',
    fontFamily: 'system-ui, -apple-system, sans-serif',
  },
  centerBox: {
    display: 'flex',
    alignItems: 'center',
    justifyContent: 'center',
    height: '100vh',
    background: '#0f172a',
    color: '#f8fafc',
    fontFamily: 'system-ui, -apple-system, sans-serif',
  },
  loginCard: {
    background: '#1e293b',
    padding: 36,
    borderRadius: 12,
    border: '1px solid #334155',
    textAlign: 'center',
    maxWidth: 380,
  },
  topbar: {
    display: 'flex',
    justifyContent: 'space-between',
    alignItems: 'center',
    padding: '10px 18px',
    background: '#020617',
    borderBottom: '1px solid #1e293b',
  },
  errorBanner: {
    display: 'flex',
    justifyContent: 'space-between',
    alignItems: 'center',
    padding: '8px 18px',
    background: '#7f1d1d',
    color: '#fecaca',
    fontSize: 13,
  },
  mainGrid: {
    display: 'grid',
    gridTemplateColumns: '320px 1fr 300px',
    flex: 1,
    overflow: 'hidden',
  },
  sidebar: {
    display: 'flex',
    flexDirection: 'column',
    borderRight: '1px solid #1e293b',
    background: '#0b1120',
    overflow: 'hidden',
  },
  threadPane: {
    display: 'flex',
    flexDirection: 'column',
    overflow: 'hidden',
  },
  notesPane: {
    display: 'flex',
    flexDirection: 'column',
    borderLeft: '1px solid #1e293b',
    background: '#0b1120',
    overflow: 'hidden',
  },
  paneHeader: {
    display: 'flex',
    justifyContent: 'space-between',
    alignItems: 'center',
    padding: '12px 14px',
    borderBottom: '1px solid #1e293b',
    fontSize: 13,
    fontWeight: 600,
  },
  scrollList: {
    flex: 1,
    overflowY: 'auto',
  },
  messagesScroll: {
    flex: 1,
    overflowY: 'auto',
    padding: 18,
  },
  convItem: {
    display: 'block',
    width: '100%',
    textAlign: 'left',
    padding: '12px 14px',
    border: 'none',
    borderBottom: '1px solid #1e293b',
    color: '#f8fafc',
    cursor: 'pointer',
  },
  previewText: {
    fontSize: 13,
    color: '#94a3b8',
    marginTop: 4,
    whiteSpace: 'nowrap',
    overflow: 'hidden',
    textOverflow: 'ellipsis',
  },
  metaRow: {
    display: 'flex',
    justifyContent: 'space-between',
    fontSize: 11,
    color: '#64748b',
    marginTop: 6,
  },
  bubble: {
    maxWidth: '72%',
    padding: '10px 14px',
    borderRadius: 12,
    lineHeight: 1.4,
  },
  composer: {
    display: 'flex',
    gap: 8,
    padding: 12,
    borderTop: '1px solid #1e293b',
    background: '#020617',
  },
  input: {
    flex: 1,
    background: '#1e293b',
    border: '1px solid #334155',
    borderRadius: 8,
    padding: '8px 12px',
    color: '#f8fafc',
    fontSize: 13,
    outline: 'none',
  },
  select: {
    background: '#1e293b',
    border: '1px solid #334155',
    borderRadius: 6,
    padding: '5px 10px',
    color: '#f8fafc',
    fontSize: 13,
  },
  primaryBtn: {
    display: 'inline-block',
    background: '#0284c7',
    color: '#fff',
    border: 'none',
    borderRadius: 8,
    padding: '8px 16px',
    fontSize: 13,
    fontWeight: 600,
    cursor: 'pointer',
    textDecoration: 'none',
  },
  secondaryBtn: {
    background: '#1e293b',
    color: '#38bdf8',
    border: '1px solid #334155',
    borderRadius: 6,
    padding: '5px 10px',
    fontSize: 12,
    fontWeight: 600,
    cursor: 'pointer',
  },
  ghostBtn: {
    background: 'transparent',
    color: '#cbd5e1',
    border: '1px solid #334155',
    borderRadius: 6,
    padding: '4px 10px',
    fontSize: 12,
    cursor: 'pointer',
  },
  pill: {
    fontSize: 11,
    fontWeight: 600,
    padding: '2px 8px',
    borderRadius: 999,
  },
  badge: {
    fontSize: 11,
    padding: '1px 6px',
    borderRadius: 4,
  },
  pagination: {
    display: 'flex',
    justifyContent: 'space-between',
    alignItems: 'center',
    padding: '8px 12px',
    borderTop: '1px solid #1e293b',
  },
  noteCard: {
    margin: 10,
    padding: 10,
    background: '#1e293b',
    borderRadius: 8,
    border: '1px solid #334155',
  },
  emptyState: {
    flex: 1,
    display: 'flex',
    alignItems: 'center',
    justifyContent: 'center',
    color: '#64748b',
    fontSize: 14,
  },
};