// DeskPet relay: WebSocket audio bridge + voice-note drop + ring status.
// Deploy free on Render/Railway:  Build: npm install   Start: npm start
const express = require('express');
const http = require('http');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024 });

const rooms = new Map();
const okKey = k => typeof k === 'string' && /^[A-Za-z0-9_-]{16,64}$/.test(k);
function getRoom(k) {
  if (!rooms.has(k)) {
    if (rooms.size >= 50) return null;
    rooms.set(k, { pet: null, web: null, ringUntil: 0, vnId: 0, vn: null });
  }
  return rooms.get(k);
}
const live = s => s && s.readyState === 1;
const send = (s, o) => { if (live(s)) s.send(JSON.stringify(o)); };

app.disable('x-powered-by');
const fs = require('fs');
app.get('/', (req, res) => {
  const f = [path.join(__dirname, 'public', 'index.html'), path.join(__dirname, 'index.html')].find(p => fs.existsSync(p));
  if (f) res.sendFile(f); else res.status(404).send('index.html missing in repo');
});
app.use(express.static(path.join(__dirname, 'public')));
app.get('/healthz', (q, s) => s.send('ok'));

// DeskPet polls this every ~3s (also keeps the free instance awake)
app.get('/status', (req, res) => {
  const r = okKey(req.query.room) && getRoom(req.query.room);
  if (!r) return res.sendStatus(403);
  res.set('Cache-Control', 'no-store');
  res.json({ ring: r.ringUntil > Date.now() && !live(r.pet), vn: r.vnId, vnLen: r.vn ? r.vn.length : 0 });
});

// Voice note: raw PCM, 16 kHz, 16-bit, mono, little-endian (max ~30s)
app.post('/vn', express.raw({ type: '*/*', limit: '1100kb' }), (req, res) => {
  const r = okKey(req.query.room) && getRoom(req.query.room);
  if (!r) return res.sendStatus(403);
  if (!Buffer.isBuffer(req.body) || req.body.length < 3200) return res.sendStatus(400);
  const len = req.body.length & ~1;
  r.vn = req.body.subarray(0, Math.min(len, 16000 * 2 * 30));
  r.vnId = Math.max(r.vnId + 1, Math.floor(Date.now() / 1000));
  res.json({ ok: true, id: r.vnId });
});
app.get('/vn', (req, res) => {
  const r = okKey(req.query.room) && getRoom(req.query.room);
  if (!r || !r.vn) return res.sendStatus(404);
  res.set('Content-Type', 'application/octet-stream');
  res.send(r.vn);
});

server.on('upgrade', (req, socket, head) => {
  const u = new URL(req.url, 'http://x');
  const room = u.searchParams.get('room'), role = u.searchParams.get('role');
  if (u.pathname !== '/ws' || !okKey(room) || !['pet', 'web'].includes(role) || !getRoom(room)) { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, ws => onConn(ws, room, role));
});

function onConn(ws, key, role) {
  const r = getRoom(key), other = role === 'pet' ? 'web' : 'pet';
  if (live(r[role])) r[role].close(4000, 'replaced');
  r[role] = ws; ws.isAlive = true;
  ws.on('pong', () => (ws.isAlive = true));
  if (role === 'pet') r.ringUntil = 0;
  const n = live(r[other]) ? 1 : 0;
  send(ws, { t: 'peer', n });
  if (n) send(r[other], { t: 'peer', n: 1 });

  ws.on('message', (data, isBinary) => {
    if (!isBinary) {
      let m; try { m = JSON.parse(data.toString()); } catch { return; }
      if (m.t === 'ring' && role === 'web' && !live(r.pet)) r.ringUntil = Date.now() + 60000;
      return;
    }
    const o = r[other];
    if (live(o) && o.bufferedAmount < 65536) o.send(data, { binary: true });   // drop audio if peer is congested
  });
  ws.on('close', () => {
    if (r[role] !== ws) return;
    r[role] = null;
    if (role === 'web') r.ringUntil = 0;
    send(r[other], { t: 'peer', n: 0 });
  });
}

setInterval(() => {
  wss.clients.forEach(ws => { if (!ws.isAlive) return ws.terminate(); ws.isAlive = false; ws.ping(); });
}, 20000);

server.listen(PORT, () => console.log('relay on', PORT));
