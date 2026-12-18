// ฉันไม่เคย - เซิร์ฟเวอร์ขนาดเล็ก
// เสิร์ฟหน้าเกม และส่งต่อ "presence" ของผู้เล่นในแต่ละห้องผ่าน WebSocket
// ตรรกะของเกมทั้งหมดอยู่ในเบราว์เซอร์ของเจ้าห้อง เซิร์ฟเวอร์แค่กระจายข้อมูล
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const PUBLIC = path.join(__dirname, 'public');
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml', '.png': 'image/png', '.ico': 'image/x-icon' };

const server = http.createServer((req, res) => {
  const url = decodeURIComponent((req.url || '/').split('?')[0]);
  const file = path.normalize(path.join(PUBLIC, url === '/' ? 'index.html' : url));
  if (!file.startsWith(PUBLIC)) { res.writeHead(403); return res.end(); }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404); return res.end('not found'); }
    res.writeHead(200, { 'Content-Type': TYPES[path.extname(file)] || 'application/octet-stream' });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024 });
const rooms = new Map(); // code -> Map(ws -> presence)
const pending = new Set();

function broadcast(code) {
  if (pending.has(code)) return;
  pending.add(code);
  setTimeout(() => {
    pending.delete(code);
    const room = rooms.get(code);
    if (!room) return;
    const list = [...room.entries()];
    for (const [ws] of list) {
      if (ws.readyState !== 1) continue;
      ws.send(JSON.stringify({ t: 'peers', peers: list.map(([w, p]) => ({ peer: w.peer, isMe: w === ws, presence: p })) }));
    }
  }, 30);
}

function leave(ws) {
  if (!ws.room) return;
  const room = rooms.get(ws.room);
  if (room) {
    room.delete(ws);
    if (room.size === 0) rooms.delete(ws.room); else broadcast(ws.room);
  }
  ws.room = null;
}

wss.on('connection', ws => {
  ws.peer = crypto.randomBytes(6).toString('hex');
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'join' && typeof m.room === 'string') {
      const code = m.room.toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 6);
      if (!code) return;
      leave(ws);
      if (!rooms.has(code)) rooms.set(code, new Map());
      const room = rooms.get(code);
      if (room.size >= 40) return ws.close(4000, 'room full');
      ws.room = code;
      room.set(ws, {});
      broadcast(code);
    } else if (m.t === 'p' && ws.room && m.p && typeof m.p === 'object') {
      rooms.get(ws.room)?.set(ws, m.p);
      broadcast(ws.room);
    }
  });
  ws.on('close', () => leave(ws));
});

// ตัดการเชื่อมต่อที่ตายแล้ว
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 20000);

server.listen(PORT, () => console.log(`ฉันไม่เคย พร้อมเล่นที่ http://localhost:${PORT}`));
