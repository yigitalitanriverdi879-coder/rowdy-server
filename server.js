'use strict';
// Rowdy & Rotten lobby and relay server. Synthora Entertainment.
// No dependencies: node server.js   (PORT is read from the environment)
// Players never see each other's IP address. The server lists rooms and forwards packets between the people in a room.
const http = require('http'), crypto = require('crypto');
const PORT = process.env.PORT || 8080;
const MAX_ROOMS = +process.env.MAX_ROOMS || 200, MAX_PER_IP = +process.env.MAX_PER_IP || 24;
const GRACE = +process.env.GRACE_MS || 25000;       // how long a dropped player keeps their seat
const MAX_FRAME = 256 * 1024, MAX_RATE = 400 * 1024; // bytes per message / bytes per second and player
const BUF_CAP = 1024 * 1024, LAG_DROP = 48 * 1024;
const rooms = new Map(), ips = new Map(), socks = new Set();
const now = () => Date.now();
const clean = (s, n) => String(s == null ? '' : s).replace(/[\u0000-\u001f\u007f\u200b-\u200f\u202a-\u202e]/g, '').trim().slice(0, n);
const int = (v, a, b) => Math.min(b, Math.max(a, Math.floor(+v) || 0));

function listRooms(ver) {
  const o = [];
  for (const r of rooms.values()) if (!r.priv && r.host.sock) o.push({ id: r.id, name: r.name, host: r.host.name, n: r.seats.size, max: r.max, diff: r.diff, day: r.day, run: r.run, ver: r.ver, ok: r.ver === ver });
  return o.sort((a, b) => (b.ok - a.ok) || ((a.n >= a.max) - (b.n >= b.max)) || (a.run - b.run)).slice(0, 60);
}
const server = http.createServer((q, s) => {
  s.setHeader('Content-Type', 'application/json');
  if (q.url === '/health') return s.end('{"ok":true}');
  s.end(JSON.stringify({ game: 'Rowdy & Rotten', rooms: rooms.size, players: [...rooms.values()].reduce((a, r) => a + r.seats.size, 0) }));
});

// ---------------------------------------------------------------- minimal RFC 6455 websocket
class Sock {
  constructor(raw, ip) {
    this.raw = raw; this.ip = ip; this.buf = Buffer.alloc(0); this.frag = null; this.op = 0; this.seen = now(); this.seat = null; this.open = true; this.bytes = 0; this.win = now(); this.ctl = 0;
    raw.setNoDelay(true); raw.on('data', d => this.data(d)); raw.on('error', () => this.gone()); raw.on('close', () => this.gone()); raw.on('end', () => this.gone());
  }
  frame(op, d) {
    if (!this.open) return;
    const n = d.length, h = n < 126 ? Buffer.from([128 | op, n]) : n < 65536 ? Buffer.from([128 | op, 126, n >> 8, n & 255]) : Buffer.alloc(10);
    if (n >= 65536) { h[0] = 128 | op; h[1] = 127; h.writeUInt32BE(0, 2); h.writeUInt32BE(n, 6); }
    this.raw.cork(); this.raw.write(h); this.raw.write(d); this.raw.uncork();
  }
  json(o) { this.frame(1, Buffer.from(JSON.stringify(o))); }
  kill(why) { if (!this.open) return; const b = Buffer.alloc(2); b.writeUInt16BE(1008); this.frame(8, Buffer.concat([b, Buffer.from(why || '')])); this.raw.end(); setTimeout(() => this.raw.destroy(), 1000).unref(); this.gone(); }
  gone() {
    if (!this.open) return; this.open = false; socks.delete(this); this.raw.destroySoon ? this.raw.destroySoon() : this.raw.destroy();
    const c = (ips.get(this.ip) || 1) - 1; c > 0 ? ips.set(this.ip, c) : ips.delete(this.ip);
    if (this.seat && this.seat.sock === this) drop(this.seat);
  }
  data(d) {
    if (!this.open) return;
    this.seen = now(); this.bytes += d.length;
    if (this.seen - this.win > 5000) { this.win = this.seen; this.bytes = 0; this.ctl = 0; }
    if (this.bytes > MAX_RATE * 5) return this.kill('too much traffic');
    this.buf = this.buf.length ? Buffer.concat([this.buf, d]) : d;
    while (this.open) {
      const b = this.buf; if (b.length < 2) return;
      const fin = b[0] & 128, op = b[0] & 15; let n = b[1] & 127, p = 2;
      if (!(b[1] & 128) || (b[0] & 112)) return this.kill('protocol');
      if (n === 126) { if (b.length < 4) return; n = b.readUInt16BE(2); p = 4; }
      else if (n === 127) { if (b.length < 10) return; if (b.readUInt32BE(2)) return this.kill('too big'); n = b.readUInt32BE(6); p = 10; }
      if (n > MAX_FRAME) return this.kill('too big');
      if (b.length < p + 4 + n) return;
      const m = b.subarray(p, p + 4), x = Buffer.allocUnsafe(n); p += 4;
      for (let i = 0; i < n; i++) x[i] = b[p + i] ^ m[i & 3];
      this.buf = b.subarray(p + n);
      if (op === 8) { this.frame(8, x.subarray(0, 2)); this.raw.end(); return this.gone(); }
      if (op === 9) { this.frame(10, x); continue; }
      if (op === 10) continue;
      if (op) { this.op = op; this.frag = fin ? null : [x]; if (!fin) continue; this.msg(op, x); }
      else { if (!this.frag) return this.kill('protocol'); this.frag.push(x); if (this.frag.reduce((a, q) => a + q.length, 0) > MAX_FRAME) return this.kill('too big'); if (fin) { const w = Buffer.concat(this.frag); this.frag = null; this.msg(this.op, w); } }
    }
  }
  msg(op, x) {
    if (op === 2) { if (this.seat) relay(this.seat, x); return; }
    if (++this.ctl > 200) return this.kill('too many requests');
    let j; try { j = JSON.parse(x.toString('utf8')); } catch (e) { return this.kill('bad message'); }
    if (j && typeof j === 'object') control(this, j);
  }
}

// ---------------------------------------------------------------- rooms
// Every seat keeps the packets it has not confirmed yet, so a phone that changes networks can carry on where it stopped.
function mkSeat(room, id, name) { return { room, id, name, sock: null, token: crypto.randomBytes(12).toString('hex'), out: [], outN: 0, acked: 0, size: 0, inN: 0, since: 0, timer: null }; }
function push(seat, buf, loose) {
  const live = seat.sock && seat.sock.open;
  if (loose) { if (!live || seat.sock.raw.writableLength > LAG_DROP) return; const b = Buffer.concat([Buffer.from([1]), buf]); return seat.sock.frame(2, b); }
  const b = Buffer.concat([Buffer.from([0]), buf]); seat.out.push(b); seat.outN++; seat.size += b.length;
  if (seat.size > BUF_CAP) return remove(seat, 'connection too slow');
  if (live) seat.sock.frame(2, b);
}
function ack(seat, n) { n = int(n, 0, seat.outN); while (seat.acked < n && seat.out.length) { seat.size -= seat.out.shift().length; seat.acked++; } }
function relay(seat, x) { // [flags u8][target u32le][payload]
  if (x.length < 5) return;
  const loose = x[0] & 1, to = x.readUInt32LE(1), h = Buffer.alloc(4); h.writeUInt32LE(seat.id);
  if (!loose && ++seat.inN % 16 === 0) seat.sock.json({ t: 'ack', n: seat.inN });
  const b = Buffer.concat([h, x.subarray(5)]);
  if (to === 0) { for (const s of [...seat.room.seats.values()]) if (s !== seat) push(s, b, loose); }
  else { const s = seat.room.seats.get(to); if (s && s !== seat) push(s, b, loose); }
}
function tell(room, o, not) { for (const s of room.seats.values()) if (s !== not && s.sock) s.sock.json(o); }
function drop(seat) {
  seat.sock = null; seat.since = now(); tell(seat.room, { t: 'away', id: seat.id }, seat);
  clearTimeout(seat.timer); seat.timer = setTimeout(() => remove(seat, 'connection lost'), GRACE);
}
function remove(seat, why) {
  const r = seat.room; if (r.seats.get(seat.id) !== seat) return;
  clearTimeout(seat.timer); r.seats.delete(seat.id);
  const s = seat.sock; if (s) { s.seat = null; seat.sock = null; s.json({ t: 'closed', why: why || '' }); }
  if (seat === r.host) { rooms.delete(r.id); for (const q of [...r.seats.values()]) { clearTimeout(q.timer); r.seats.delete(q.id); if (q.sock) { q.sock.seat = null; q.sock.json({ t: 'closed', why: 'The host closed the game.' }); } } }
  else tell(r, { t: 'leave', id: seat.id });
}
function code() { const a = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; for (;;) { let s = ''; for (const b of crypto.randomBytes(5)) s += a[b & 31]; if (!rooms.has(s)) return s; } }
function control(k, j) {
  const seat = k.seat, err = m => k.json({ t: 'err', m });
  switch (j.t) {
    case 'list': return k.json({ t: 'rooms', list: listRooms(clean(j.v, 16)), on: [...rooms.values()].reduce((a, r) => a + r.seats.size, 0) });
    case 'ping': return k.json({ t: 'pong', c: +j.c || 0 });
    case 'host': {
      if (seat) return; if (rooms.size >= MAX_ROOMS) return err('The server is full. Try again in a minute.');
      const nm = clean(j.name, 18) || 'Player', r = { id: code(), name: clean(j.room, 28) || nm + "'s crew", ver: clean(j.v, 16), max: int(j.max || 4, 2, 4), diff: int(j.diff, 0, 2), day: int(j.day || 1, 1, 9999), run: false, priv: !!j.priv, seats: new Map(), next: 2 };
      const s = mkSeat(r, 1, nm); r.host = s; r.seats.set(1, s); rooms.set(r.id, r); s.sock = k; k.seat = s;
      return k.json({ t: 'hosted', room: r.id, id: 1, token: s.token });
    }
    case 'join': {
      if (seat) return; const r = rooms.get(clean(j.room, 8).toUpperCase());
      if (!r) return err('That game no longer exists.');
      if (r.ver !== clean(j.v, 16)) return err('Different game version. Everyone needs the same build (host has ' + r.ver + ').');
      if (r.seats.size >= r.max) return err('That game is full.');
      const s = mkSeat(r, r.next++, clean(j.name, 18) || 'Player'), peers = [...r.seats.keys()]; r.seats.set(s.id, s); s.sock = k; k.seat = s;
      k.json({ t: 'joined', room: r.id, id: s.id, token: s.token, peers }); return tell(r, { t: 'enter', id: s.id }, s);
    }
    case 'resume': {
      if (seat) return; const r = rooms.get(clean(j.room, 8)), s = r && r.seats.get(+j.id);
      if (!s || !s.token || s.token !== j.token) return k.json({ t: 'closed', why: 'Your seat expired.' });
      if (s.sock) { const o = s.sock; s.sock = null; o.seat = null; o.kill('replaced'); }
      clearTimeout(s.timer); ack(s, j.got); s.sock = k; k.seat = s;
      k.json({ t: 'resumed', got: s.inN, peers: [...r.seats.keys()].filter(i => i !== s.id) }); for (const b of s.out) k.frame(2, b);
      return tell(r, { t: 'back', id: s.id }, s);
    }
    case 'ack': return seat && ack(seat, j.n);
    case 'info': if (seat && seat === seat.room.host) { const r = seat.room; if ('day' in j) r.day = int(j.day, 1, 9999); if ('diff' in j) r.diff = int(j.diff, 0, 2); if ('run' in j) r.run = !!j.run; } return;
    case 'kick': if (seat && seat === seat.room.host) { const s = seat.room.seats.get(+j.id); if (s && s !== seat) remove(s, 'The host removed you from the game.'); } return;
    case 'bye': if (seat) { k.seat = null; seat.sock = null; remove(seat); } return;
  }
}
server.on('upgrade', (q, raw) => {
  const key = q.headers['sec-websocket-key'], fwd = String(q.headers['x-forwarded-for'] || '').split(',')[0].trim(), ip = fwd || raw.remoteAddress || '?';
  raw.on('error', () => { });
  if (!key || (ips.get(ip) || 0) >= MAX_PER_IP) { raw.end('HTTP/1.1 429 Too Many Requests\r\nConnection: close\r\n\r\n'); return; }
  ips.set(ip, (ips.get(ip) || 0) + 1);
  raw.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64') + '\r\n\r\n');
  socks.add(new Sock(raw, ip));
});
setInterval(() => { const t = now(); for (const s of [...socks]) { if (t - s.seen > 20000) { s.raw.destroy(); s.gone(); } else if (t - s.seen > 6000) s.frame(9, Buffer.alloc(0)); } }, 3000).unref();
server.listen(PORT, () => console.log('Rowdy & Rotten server on port ' + PORT));
process.on('uncaughtException', e => console.error('uncaught', e));
