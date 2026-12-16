/* Жизнь в Одессе — мини-сервер мультиплеера без зависимостей: node server.js
   Раздаёт index.html (со сжатием) и пересылает между игроками позиции (presence) и события hit/died по WebSocket /ws.
   Комнаты: игрок попадает в комнату по коду из поля k (часть до двоеточия, например «ab12:coop»). Чужие комнаты друг друга не видят и ничего не получают. */
'use strict';
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto'), zlib = require('zlib');
const PORT = +process.env.PORT || 3000, MAXP = +process.env.MAX_PLAYERS || 32, MAXMSG = 4096;
const INDEX = path.join(__dirname, 'index.html');
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const KEYS = ['k', 'n', 'x', 'y', 'z', 'r', 'p', 'w', 'f', 'hp', 'a', 'sk', 'sd', 'c', 'ct', 'lv', 'cr', 'wn', 'pc', 'ou']; /* c, ct: chat text and counter; lv: where the player is; cr: car under a driver */
const clients = new Map();
/* страница читается один раз и отдаётся со сжатием; при замене index.html подхватывается сама */
let page = null, gz = null, tag = '';
function load() {
  try { page = fs.readFileSync(INDEX); gz = zlib.gzipSync(page, { level: 9 }); tag = '"' + crypto.createHash('sha1').update(page).digest('hex').slice(0, 16) + '"'; }
  catch (e) { page = gz = null; }
}
load();
try { fs.watchFile(INDEX, { interval: 5000 }, load); } catch (e) {}

const server = http.createServer((req, res) => {
  const u = (req.url || '/').split('?')[0];
  if (u === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); res.end('ok ' + clients.size + ' rooms ' + new Set([...clients.values()].map(o => o.room).filter(Boolean)).size); return; }
  if (u === '/' || u === '/index.html') {
    if (!page) { res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' }); res.end('index.html not found next to server.js'); return; }
    const h = { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', 'ETag': tag, 'Vary': 'Accept-Encoding' };
    if (req.headers['if-none-match'] === tag) { res.writeHead(304, h); res.end(); return; }
    const zip = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
    if (zip) h['Content-Encoding'] = 'gzip';
    const body = zip ? gz : page;
    h['Content-Length'] = body.length;
    res.writeHead(200, h);
    res.end(req.method === 'HEAD' ? undefined : body);
    return;
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' }); res.end('not found');
});

function frame(op, data) {
  const p = Buffer.isBuffer(data) ? data : Buffer.from(data), n = p.length;
  let h;
  if (n < 126) h = Buffer.from([128 | op, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 128 | op; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 128 | op; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, p]);
}
const send = (c, obj) => { if (c.sock.writable) c.sock.write(frame(1, JSON.stringify(obj))); };
const roomOf = k => (typeof k === 'string' && k) ? k.split(':')[0].slice(0, 24) : null;
/* рассылка только тем, кто сидит в той же комнате */
const others = (c, obj) => { if (!c.room) return; const s = frame(1, JSON.stringify(obj)); for (const o of clients.values()) if (o !== c && o.room === c.room && o.sock.writable) o.sock.write(s); };
function setRoom(c, nr) {
  if (c.room === nr) return;
  const old = c.room;
  if (old) for (const o of clients.values()) if (o !== c && o.room === old) { send(o, { t: 'leave', peer: c.id }); send(c, { t: 'leave', peer: o.id }); }
  c.room = nr;
  if (nr) for (const o of clients.values()) if (o !== c && o.room === nr) {
    send(c, { t: 'join', peer: o.id }); send(c, { t: 'pres', peer: o.id, p: o.pres });
    send(o, { t: 'join', peer: c.id }); send(o, { t: 'pres', peer: c.id, p: c.pres });
  }
}
function drop(c) {
  if (!clients.delete(c.id)) return;
  try { c.sock.destroy(); } catch (e) {}
  others(c, { t: 'leave', peer: c.id });
  c.room = null;
}
function cleanPres(p) {
  const o = {};
  if (!p || typeof p !== 'object') return o;
  for (const k of KEYS) {
    const v = p[k];
    if (v === null) o[k] = null;
    else if (typeof v === 'number' && isFinite(v)) o[k] = v;
    else if (typeof v === 'string') o[k] = v.slice(0, k === 'c' ? 64 : 40);
  }
  return o;
}
function onMessage(c, text) {
  const now = Date.now();
  if (now - c.win > 1000) { c.win = now; c.cnt = 0; }
  if (++c.cnt > 60) return;                       /* не больше 60 сообщений в секунду от одного игрока */
  let m; try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;
  if (m.t === 'pres') {
    const p = cleanPres(m.p); Object.assign(c.pres, p);
    if ('k' in p) setRoom(c, roomOf(p.k));
    others(c, { t: 'pres', peer: c.id, p });
  } else if (m.t === 'ev' && (m.topic === 'hit' || m.topic === 'died')) {
    const d = m.data;
    if (!d || typeof d !== 'object' || JSON.stringify(d).length > 300) return;
    const out = { t: 'ev', topic: m.topic, data: d, peer: c.id };
    if (m.topic === 'hit' && typeof d.to === 'string') { const o = clients.get(d.to); if (o && c.room && o.room === c.room) send(o, out); }
    else others(c, out);
  }
}
function onData(c, chunk) {
  c.buf = Buffer.concat([c.buf, chunk]);
  while (c.buf.length >= 2) {
    const b0 = c.buf[0], b1 = c.buf[1], fin = !!(b0 & 128), op = b0 & 15, masked = !!(b1 & 128);
    let len = b1 & 127, off = 2;
    if (len === 126) { if (c.buf.length < 4) return; len = c.buf.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (c.buf.length < 10) return; len = Number(c.buf.readBigUInt64BE(2)); off = 10; }
    if (len > MAXMSG || !masked) { drop(c); return; }
    if (c.buf.length < off + 4 + len) return;
    const mask = c.buf.subarray(off, off + 4), pl = Buffer.from(c.buf.subarray(off + 4, off + 4 + len));
    for (let i = 0; i < pl.length; i++) pl[i] ^= mask[i & 3];
    c.buf = c.buf.subarray(off + 4 + len);
    if (op === 8) { try { c.sock.write(frame(8, Buffer.alloc(0))); } catch (e) {} drop(c); return; }
    if (op === 9) { c.sock.write(frame(10, pl)); continue; }
    if (op === 10) { c.alive = true; continue; }
    if (op === 1 || op === 0) {
      c.frag = op === 1 ? [pl] : (c.frag || []).concat([pl]);
      if (Buffer.concat(c.frag).length > MAXMSG) { drop(c); return; }
      if (fin) { const t = Buffer.concat(c.frag).toString('utf8'); c.frag = null; onMessage(c, t); }
    }
  }
}
server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if ((req.url || '').split('?')[0] !== '/ws' || !key || clients.size >= MAXP) { sock.end('HTTP/1.1 400 Bad Request\r\n\r\n'); return; }
  const acc = crypto.createHash('sha1').update(key + GUID).digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acc + '\r\n\r\n');
  sock.setNoDelay(true);
  const c = { id: crypto.randomBytes(4).toString('hex'), sock, buf: Buffer.alloc(0), pres: {}, room: null, win: 0, cnt: 0, alive: true, frag: null };
  clients.set(c.id, c);
  sock.on('data', d => onData(c, d));
  sock.on('close', () => drop(c));
  sock.on('error', () => drop(c));
  send(c, { t: 'hello', id: c.id, peers: [] });   /* игрок увидит других, когда войдёт в комнату (первое присутствие с полем k) */
});
setInterval(() => {                               /* проверка живых соединений */
  for (const c of clients.values()) {
    if (!c.alive) { drop(c); continue; }
    c.alive = false; try { c.sock.write(frame(9, Buffer.alloc(0))); } catch (e) {}
  }
}, 25000);
server.listen(PORT, () => console.log('Жизнь в Одессе: сервер запущен, порт ' + PORT + ' — откройте http://localhost:' + PORT));
