// 팔도 직업 탐험대: 방 중계 서버 (Vercel용). 팀명과 게임 화면을 메모리에만 두고 3시간 뒤 지운다
import { createServer } from 'node:http';
import { WebSocketServer } from 'ws';
const rooms = new Map(), sess = new Map(), HOUR = 3600e3, MAX = 60000, ME = Math.random().toString(36).slice(2, 7);
const str = (v, n) => String(v ?? '').replace(/[\u0000-\u001f]/g, '').trim().slice(0, n);
const all = (r, m) => { if (m) r.clients.forEach(c => c.conn?.send(m)); };
const sweep = () => { for (const [c, r] of rooms) if (Date.now() - r.t > 3 * HOUR) { r.host?.close(); r.clients.forEach(x => x.conn?.close()); rooms.delete(c); } };
const newCode = () => { for (let i = 0; i < 400; i++) { const c = String(1000 + Math.floor(Math.random() * 9000)); if (!rooms.has(c)) return c; } };
// 진행 화면이 다른 서버로 옮겨 갔을 수 있으면 학생 기기도 다시 접속하게 한다
const chase = r => { clearTimeout(r.tm); r.tm = setTimeout(() => { if (!r.host) r.clients.forEach(c => c.conn?.close()); }, 5000); };
function handle(conn, m) {
  const now = Date.now();
  if (now - conn.at > 1000) { conn.at = now; conn.n = 0; }
  if (++conn.n > 80 || !m || typeof m !== 'object' || m.a === 'hb') return;
  if (m.a === 'host') {
    sweep();
    const key = str(m.key, 40); if (key.length < 12) return;
    let code = /^\d{4}$/.test(m.code || '') ? m.code : null, r = code && rooms.get(code);
    if (r && r.key !== key) return conn.send({ e: 'err', m: 'taken' });
    if (!r) {
      code = code || newCode(); if (!code || rooms.size >= 300) return conn.send({ e: 'err', m: 'full' });
      r = { code, key, host: null, sync: null, clients: new Map(), t: now }; rooms.set(code, r);
    }
    if (r.host && r.host !== conn) { const old = r.host; r.host = null; old.room = null; old.close(); }
    clearTimeout(r.tm); r.host = conn; conn.room = r; conn.role = 'host'; r.t = now;
    conn.send({ e: 'hosted', code });
    r.clients.forEach((c, id) => c.conn && conn.send({ e: 'join', id, name: c.name, tok: c.tok }));
    return all(r, { e: 'host', on: 1 });
  }
  if (m.a === 'join') {
    const r = rooms.get(str(m.code, 4)); if (!r) return conn.send({ e: 'err', m: 'noroom' });
    const id = str(m.id, 40), name = str(m.name, 10), tok = str(m.tok, 8); if (id.length < 8 || !name) return;
    if (!r.clients.has(id) && r.clients.size >= 40) return conn.send({ e: 'err', m: 'full' });
    const old = r.clients.get(id)?.conn; if (old && old !== conn) { old.room = null; old.close(); }
    r.clients.set(id, { conn, name, tok }); conn.room = r; conn.role = 'team'; conn.id = id;
    if (r.host) r.host.send({ e: 'join', id, name, tok }); else { conn.send({ e: 'host', on: 0 }); chase(r); }
    return;
  }
  const r = conn.room; if (!r) return;
  if (conn.role !== 'host') { if (m.a === 'act') r.host?.send({ e: 'act', id: conn.id, m: m.m }); return; }
  r.t = now;
  if (m.a === 'all') { if (m.m?.e === 'sync') r.sync = m.m; all(r, m.m); }
  else if (m.a === 'to') { const c = r.clients.get(m.id); if (!c) return; c.conn?.send(m.m); if (m.m?.e === 'no') r.clients.delete(m.id); else if (r.sync) c.conn?.send(r.sync); }
  else if (m.a === 'end') { all(r, { e: 'bye' }); rooms.delete(r.code); }
}
function gone(conn) {
  const r = conn.room; if (!r) return; conn.room = null;
  if (conn.role === 'host') { if (r.host === conn) { r.host = null; all(r, { e: 'host', on: 0 }); chase(r); } }
  else { const c = r.clients.get(conn.id); if (c?.conn === conn) { c.conn = null; r.host?.send({ e: 'gone', id: conn.id }); } }
}
// 웹소켓이 막힌 학교망을 위한 긴 폴링
function httpConn(sid) {
  let s = sess.get(sid);
  if (!s) {
    s = { q: [], at: 0, n: 0 }; sess.set(sid, s);
    s.send = o => { s.q.push(o); if (s.q.length > 400) s.q.splice(0, 200); s.flush?.(); };
    s.close = () => { s.q.push({ e: 'closed' }); s.flush?.(); sess.delete(sid); };
  }
  clearTimeout(s.tm); s.tm = setTimeout(() => { gone(s); sess.delete(sid); }, 25e3);
  return s;
}
const server = createServer((req, res) => {
  const out = (c, o) => { res.writeHead(c, { 'content-type': 'application/json', 'cache-control': 'no-store' }); res.end(JSON.stringify(o)); };
  if (req.method !== 'POST') return out(200, { ok: 1, rooms: rooms.size, id: ME });
  let b = ''; req.on('data', d => { b += d; if (b.length > MAX * 4) req.destroy(); });
  req.on('end', () => {
    let j; try { j = JSON.parse(b); } catch { return out(400, {}); }
    const sid = str(j.sid, 40); if (sid.length < 12 || !Array.isArray(j.msgs)) return out(400, {});
    if (!sess.has(sid) && sess.size > 2000) return out(503, {});
    const s = httpConn(sid); j.msgs.slice(0, 50).forEach(m => handle(s, m));
    if (j.send) return out(200, []);
    s.flush?.();
    const f = () => { if (s.flush !== f) return; s.flush = null; clearTimeout(t); out(200, s.q.splice(0)); }, t = setTimeout(f, 12e3);
    s.flush = f; res.on('close', () => { if (s.flush === f) { s.flush = null; clearTimeout(t); } });
    if (s.q.length) f();
  });
});
new WebSocketServer({ server, maxPayload: MAX }).on('connection', ws => {
  const conn = { at: 0, n: 0, send: o => ws.readyState === 1 && ws.send(JSON.stringify(o)), close: () => ws.close(1000) };
  ws.on('message', d => { try { handle(conn, JSON.parse(d)); } catch (e) { console.error(e.message); } });
  ws.on('close', () => gone(conn)); ws.on('error', () => {});
});
export default server;
