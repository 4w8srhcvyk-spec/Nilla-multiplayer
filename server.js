// nilla multiplayer server: одна комната на сервере, раздаёт игру и ретранслирует сообщения.
// Без внешних библиотек. Нужен только Node.js 18 или новее.
//   node server.js        (порт берётся из переменной PORT, по умолчанию 8080)
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = parseInt(process.env.PORT, 10) || 8080;
const MAX_PER_ROOM = parseInt(process.env.MAX_PLAYERS, 10) || 32;
const ALLOWED = (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean);
const PUBLIC = path.join(__dirname, 'public');
const MAX_PAYLOAD = 16 * 1024;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.txt': 'text/plain; charset=utf-8', '.png': 'image/png', '.ico': 'image/x-icon', '.svg': 'image/svg+xml' };
const FORBIDDEN = new Set(['__proto__', 'constructor', 'prototype']);

// ---------- раздача файлов игры ----------
const server = http.createServer((req, res) => {
  let p;
  try { p = decodeURIComponent((req.url || '/').split('?')[0]); } catch (e) { res.writeHead(400); res.end(); return; }
  if (p === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); res.end('ok'); return; }
  if (p === '/') p = '/index.html';
  const file = path.resolve(PUBLIC, '.' + path.normalize('/' + p));
  if (!file.startsWith(PUBLIC + path.sep)) { res.writeHead(403); res.end('Forbidden'); return; }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404, { 'Content-Type': 'text/plain' }); res.end('Not found'); return; }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file).toLowerCase()] || 'application/octet-stream', 'Cache-Control': 'no-cache' });
    res.end(data);
  });
});

// ---------- WebSocket (RFC 6455), только то, что нужно игре ----------
const rooms = new Map();

function sendFrame(c, op, payload) {
  if (c.socket.destroyed) return;
  const len = payload.length;
  let h;
  if (len < 126) h = Buffer.from([0x80 | op, len]);
  else if (len < 65536) { h = Buffer.alloc(4); h[0] = 0x80 | op; h[1] = 126; h.writeUInt16BE(len, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x80 | op; h[1] = 127; h.writeUInt32BE(0, 2); h.writeUInt32BE(len, 6); }
  c.socket.write(Buffer.concat([h, payload]));
}
function sendJson(c, obj) { sendFrame(c, 1, Buffer.from(JSON.stringify(obj))); }
function broadcast(room, obj, except) {
  const data = Buffer.from(JSON.stringify(obj));
  for (const c of room.clients.values()) if (c !== except) sendFrame(c, 1, data);
}
function dropClient(c) {
  if (c.closed) return;
  c.closed = true;
  const room = c.room;
  room.clients.delete(c.id);
  if (!room.clients.size) rooms.delete(room.name);
  else broadcast(room, { t: 'left', id: c.id }, null);
  try { c.socket.destroy(); } catch (e) { /* уже закрыт */ }
}

function handleMessage(c, text) {
  const now = Date.now();
  if (now - c.win > 1000) { c.win = now; c.n = 0; }
  c.n++;
  if (c.n > 600) { dropClient(c); return; }
  if (c.n > 150) return;
  let m;
  try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;
  if (m.t === 'pres' && m.p && typeof m.p === 'object' && !Array.isArray(m.p)) {
    const clean = {};
    for (const k of Object.keys(m.p)) if (!FORBIDDEN.has(k) && k.length <= 16) clean[k] = m.p[k];
    Object.assign(c.p, clean);
    if (JSON.stringify(c.p).length > 4096) { c.p = {}; return; }
    broadcast(c.room, { t: 'pres', id: c.id, p: clean }, c);
  } else if (m.t === 'ev' && typeof m.topic === 'string' && m.topic.length <= 32) {
    broadcast(c.room, { t: 'ev', topic: m.topic, data: m.data, id: c.id }, null);
  }
}

function onData(c, chunk) {
  c.buf = Buffer.concat([c.buf, chunk]);
  for (;;) {
    const b = c.buf;
    if (b.length < 2) return;
    const fin = (b[0] & 0x80) !== 0, op = b[0] & 0x0f, masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) {
      if (b.length < 10) return;
      if (b.readUInt32BE(2) > 0) { dropClient(c); return; }
      len = b.readUInt32BE(6); off = 10;
    }
    if (len > MAX_PAYLOAD || !masked) { dropClient(c); return; }
    if (b.length < off + 4 + len) return;
    const mask = b.subarray(off, off + 4);
    const payload = Buffer.from(b.subarray(off + 4, off + 4 + len));
    for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
    c.buf = b.subarray(off + 4 + len);
    if (op === 8) { sendFrame(c, 8, Buffer.alloc(0)); dropClient(c); return; }
    if (op === 9) { sendFrame(c, 10, payload); continue; }
    if (op === 10) { c.alive = true; continue; }
    if (op === 1) c.frag = [];
    if (op === 1 || op === 0) {
      if (!c.frag) continue;
      c.frag.push(payload);
      c.fragLen = (c.fragLen || 0) + payload.length;
      if (c.fragLen > MAX_PAYLOAD) { dropClient(c); return; }
      if (fin) {
        const text = Buffer.concat(c.frag).toString('utf8');
        c.frag = null; c.fragLen = 0;
        handleMessage(c, text);
      }
    }
  }
}

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  const origin = req.headers.origin;
  if (String(req.headers.upgrade || '').toLowerCase() !== 'websocket' || !key) { socket.destroy(); return; }
  if (ALLOWED.length && origin && !ALLOWED.includes(origin)) { socket.write('HTTP/1.1 403 Forbidden\r\n\r\n'); socket.destroy(); return; }
  let name = 'lobby';
  try { name = (new URL(req.url, 'http://x').searchParams.get('room') || 'lobby').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 32) || 'lobby'; } catch (e) { /* по умолчанию */ }
  let room = rooms.get(name);
  if (!room) { room = { name, clients: new Map() }; rooms.set(name, room); }
  if (room.clients.size >= MAX_PER_ROOM) { socket.write('HTTP/1.1 503 Service Unavailable\r\n\r\n'); socket.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  const c = { socket, room, id: crypto.randomBytes(5).toString('hex'), p: {}, buf: Buffer.alloc(0), alive: true, closed: false, win: Date.now(), n: 0, frag: null, fragLen: 0 };
  sendJson(c, { t: 'hello', id: c.id, peers: [...room.clients.values()].map(x => ({ id: x.id, p: x.p })) });
  broadcast(room, { t: 'join', id: c.id, p: {} }, null);
  room.clients.set(c.id, c);
  socket.on('data', chunk => onData(c, chunk));
  socket.on('close', () => dropClient(c));
  socket.on('error', () => dropClient(c));
});

setInterval(() => {
  for (const room of rooms.values()) {
    for (const c of [...room.clients.values()]) {
      if (!c.alive) { dropClient(c); continue; }
      c.alive = false;
      sendFrame(c, 9, Buffer.alloc(0));
    }
  }
}, 30000).unref();

if (require.main === module) {
  server.listen(PORT, () => console.log('nilla: http://localhost:' + PORT + ' (игра и мультиплеер)'));
}
module.exports = server;
