#!/usr/bin/env node
// RetroPocket relay server
// ---------------------------------------------------------------------------
// ตัวกลางเล่นกับเพื่อนผ่านเน็ต (เน็ตมือถือต่อตรงกันไม่ได้ จึงต้องมีตัวกลาง)
//  - เจ้าบ้านเปิดห้อง → ได้รหัส 6 หลัก
//  - เพื่อนใส่รหัส → ตัวกลางจับคู่ แล้วส่งต่อข้อมูลระหว่างสองเครื่องตรงๆ (ไม่แกะ ไม่เก็บ)
//
// โปรโตคอล: บรรทัดแรกของแต่ละฝั่งเป็น JSON ปิดด้วย \n หลังจับคู่แล้วเป็นท่อส่งข้อมูลดิบ
//   เจ้าบ้าน → {"app":"retropocket","v":1,"op":"host","name","system","title","room"?,"token"?}
//            ← {"ok":true,"room":"123456","token":"..."}   แล้ว {"op":"wait"} ทุก 20 วิ
//            ← {"op":"paired","name":"ชื่อเพื่อน"}           แล้วเป็นท่อ
//   เพื่อน   → {"app":"retropocket","v":1,"op":"join","room":"123456","name"}
//            ← {"ok":true,"name","system","title"}          แล้วเป็นท่อ
//   ดูห้อง  → {"app":"retropocket","v":1,"op":"info","room":"123456"}
//            ← {"ok":true,"name","system","title","busy":false}
//   ผิดพลาด ← {"ok":false,"error":"no_room|busy|bad_token|full|bad_request|rate_limited"}
//
// เพื่อน (เปิดค้างไว้ตลอดที่แอปเปิดอยู่ ส่ง JSON ทีละบรรทัดทั้งสองทาง):
//   → {"app":"retropocket","v":1,"op":"presence","id":"<ลับ>","code":"K7Q2M9XA","name","friends":[...],"state":{...}}
//   ← {"op":"hello","code"} หรือ {"op":"error","error":"code_taken"}
//   → {"op":"status","state":{"s":"idle|playing","game","system"}}   → {"op":"friends","friends":[...]}
//   → {"op":"invite","to","room","game","system"}                     → {"op":"invite_reply","to","accept","reason"}
//   → {"op":"ping"}
//   ← {"op":"friends","list":[{"code","name","mutual","online","s","game","system"}]}
//   ← {"op":"friend_request","from","name"}  ← {"op":"invite","from","name","room","game","system"}
//   ← {"op":"invite_reply","from","name","accept","reason"}  ← {"op":"pong"}
//   เห็นสถานะ/ชวนกันได้เฉพาะคนที่เพิ่มกันและกันแล้ว (เพื่อนทั้งสองฝั่ง)
//
// รัน:  node relay.js            (พอร์ต 7777)
//       PORT=9000 node relay.js
// ไม่ต้องติดตั้งอะไรเพิ่ม ใช้แค่ Node.js 18 ขึ้นไป
//
// พอร์ตเดียวรับได้ 2 แบบ (ดูจากไบต์แรกที่ส่งมา):
//   - TCP ตรง (แอปต่อ "IP:7777")         → ใช้บน VPS
//   - WebSocket (แอปต่อ "wss://…")      → ใช้บนโฮสต์ฟรีที่รับแค่ HTTP เช่น Render / Cloudflare Tunnel
//   - HTTP ธรรมดา (เช่น เปิดในเบราว์เซอร์) → ตอบ "RetroPocket relay OK" ไว้เช็กว่าเซิร์ฟเวอร์ทำงาน
// อยู่หลังพร็อกซี (Render) ตั้ง TRUST_PROXY=1 ให้ใช้ IP จริงจาก X-Forwarded-For (Render ตั้งให้เองแล้ว)
// ---------------------------------------------------------------------------
'use strict';

const net = require('net');
const { Duplex } = require('stream');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const PORT = parseInt(process.env.PORT || '7777', 10);
const MAX_ROOMS = parseInt(process.env.MAX_ROOMS || '2000', 10);
const MAX_CONN_PER_IP = parseInt(process.env.MAX_CONN_PER_IP || '30', 10);
const ROOM_IDLE_MS = 10 * 60 * 1000;      // ห้องที่ไม่มีเจ้าบ้านรออยู่และไม่ได้เล่นกัน ลบหลัง 10 นาที
const HANDSHAKE_TIMEOUT_MS = 15 * 1000;   // ต้องส่งบรรทัดแรกภายใน 15 วิ
const PIPE_IDLE_MS = 60 * 1000;           // ระหว่างเล่น เงียบเกิน 60 วิ = หลุด (แอปส่งสัญญาณทุก 0.25 วิ)
const WAIT_PING_MS = 20 * 1000;           // ส่งสัญญาณให้เจ้าบ้านที่รอ กันเน็ตมือถือตัดสายเงียบ
const JOIN_LIMIT_PER_MIN = 30;            // กันคนเดารหัสห้อง
const PRESENCE_IDLE_MS = 75 * 1000;       // แอปส่ง ping ทุก 25 วิ
const INVITES_PER_MIN = 12;
const MAX_FRIENDS = 200;
// เก็บว่ารหัสเพื่อนไหนเป็นของเครื่องไหน (กันคนอื่นแอบใช้รหัสเรา) ไว้ในไฟล์ จะได้ไม่หายตอนรีสตาร์ท
const STATE_DIR = process.env.STATE_DIRECTORY || process.env.STATE_DIR || __dirname;
const ACCOUNTS_FILE = path.join(STATE_DIR, 'accounts.json');
const ACCOUNT_TTL_MS = 180 * 24 * 3600 * 1000; // ไม่เปิดแอปเกิน 180 วัน คืนรหัสให้คนอื่นใช้ได้
// Render ตั้งตัวแปร RENDER ให้เอง: ทุกคนต่อผ่านพร็อกซีของ Render จึงต้องดู IP จริงจาก header
const TRUST_PROXY = process.env.TRUST_PROXY === '1' || !!process.env.RENDER;
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const WS_MAX_FRAME = 4 * 1024 * 1024;

/** room code -> { token, name, system, title, waiting: socket|null, session: {a,b}|null, touched } */
const rooms = new Map();
const connPerIp = new Map();
const joinAttempts = new Map();           // ip -> [timestamps]
let pairedTotal = 0;

function log(...args) {
  console.log(new Date().toISOString(), ...args);
}

function send(sock, obj) {
  if (!sock.destroyed) sock.write(JSON.stringify(obj) + '\n');
}

function fail(sock, error) {
  send(sock, { ok: false, error });
  sock.end();
  setTimeout(() => sock.destroy(), 2000);
}

function newRoomCode() {
  for (let i = 0; i < 50; i++) {
    const code = String(crypto.randomInt(0, 1000000)).padStart(6, '0');
    if (!rooms.has(code)) return code;
  }
  return null;
}

function clean(str, max) {
  return String(str || '').replace(/[\u0000-\u001f]/g, '').slice(0, max);
}

function rateLimited(ip) {
  const now = Date.now();
  const list = (joinAttempts.get(ip) || []).filter((t) => now - t < 60 * 1000);
  list.push(now);
  joinAttempts.set(ip, list);
  return list.length > JOIN_LIMIT_PER_MIN;
}

/** ต่อท่อสองฝั่งเข้าหากัน ฝั่งไหนปิด อีกฝั่งปิดตาม */
function pipe(room, host, guest, hostLeftover, guestLeftover) {
  const session = { a: host, b: guest };
  room.session = session;
  room.touched = Date.now();
  pairedTotal++;
  for (const s of [host, guest]) {
    s.setTimeout(PIPE_IDLE_MS);
    s.on('timeout', () => s.destroy());
  }
  if (guestLeftover && guestLeftover.length) host.write(guestLeftover);
  if (hostLeftover && hostLeftover.length) guest.write(hostLeftover);
  host.pipe(guest);
  guest.pipe(host);
  const end = () => {
    host.destroy();
    guest.destroy();
    if (room.session === session) {
      room.session = null;
      room.touched = Date.now();
    }
  };
  host.on('close', end);
  guest.on('close', end);
  host.on('error', end);
  guest.on('error', end);
}

function handleHost(sock, msg, leftover) {
  let code = clean(msg.room, 6);
  let room = code ? rooms.get(code) : null;
  if (room) {
    // เจ้าบ้านกลับมารอเพื่อนคนต่อไปในห้องเดิม ต้องมี token ที่ได้ตอนเปิดห้อง
    if (msg.token !== room.token) return fail(sock, 'bad_token');
    if (room.waiting && room.waiting !== sock) room.waiting.destroy();
    if (room.session) { room.session.a.destroy(); room.session.b.destroy(); room.session = null; }
  } else {
    if (code) return fail(sock, 'no_room'); // ห้องหมดอายุแล้ว แอปจะขอห้องใหม่
    if (rooms.size >= MAX_ROOMS) return fail(sock, 'full');
    code = newRoomCode();
    if (!code) return fail(sock, 'full');
    room = { token: crypto.randomBytes(12).toString('hex'), session: null, waiting: null };
    rooms.set(code, room);
    log('room open', code, sock.remoteAddress);
  }
  room.name = clean(msg.name, 24) || 'Player 1';
  room.system = clean(msg.system, 16);
  room.title = clean(msg.title, 120);
  room.waiting = sock;
  room.touched = Date.now();
  room.hostLeftover = leftover;
  send(sock, { ok: true, room: code, token: room.token });

  const ping = setInterval(() => send(sock, { op: 'wait' }), WAIT_PING_MS);
  sock.once('paired', () => clearInterval(ping));
  sock.on('close', () => {
    clearInterval(ping);
    if (room.waiting === sock) {
      room.waiting = null;
      room.touched = Date.now();
    }
  });
}

function roomInfo(room) {
  return { name: room.name, system: room.system, title: room.title };
}

function handleJoin(sock, msg, leftover) {
  const ip = sock.remoteAddress;
  if (rateLimited(ip)) return fail(sock, 'rate_limited');
  const code = clean(msg.room, 6);
  const room = rooms.get(code);
  if (!room) return fail(sock, 'no_room');
  const host = room.waiting;
  if (!host || host.destroyed) return fail(sock, room.session ? 'busy' : 'no_room');
  room.waiting = null;
  host.emit('paired');
  send(sock, Object.assign({ ok: true }, roomInfo(room)));
  send(host, { op: 'paired', name: clean(msg.name, 24) || 'Player 2' });
  log('paired', code, host.remoteAddress, '<->', ip);
  pipe(room, host, sock, room.hostLeftover, leftover);
  room.hostLeftover = null;
}

function handleInfo(sock, msg) {
  if (rateLimited(sock.remoteAddress)) return fail(sock, 'rate_limited');
  const room = rooms.get(clean(msg.room, 6));
  if (!room) return fail(sock, 'no_room');
  send(sock, Object.assign({ ok: true, busy: !room.waiting }, roomInfo(room)));
  sock.end();
}

// ---------------------------------------------------------------------------
//  เพื่อน: รหัสเพื่อน + สถานะออนไลน์ + คำชวน
// ---------------------------------------------------------------------------

/** code -> { hash, name, friends:Set, lastSeen }  (เก็บลงไฟล์) */
const accounts = new Map();
/** code -> { sock, state, inviteTimes:[] }  (เฉพาะคนที่ออนไลน์) */
const online = new Map();
let accountsDirty = false;

function loadAccounts() {
  try {
    const data = JSON.parse(fs.readFileSync(ACCOUNTS_FILE, 'utf8'));
    const now = Date.now();
    for (const [code, a] of Object.entries(data)) {
      if (now - (a.lastSeen || 0) > ACCOUNT_TTL_MS) continue;
      accounts.set(code, { hash: a.hash, name: a.name || '', friends: new Set(a.friends || []), lastSeen: a.lastSeen });
    }
    log(`loaded ${accounts.size} accounts`);
  } catch (e) {
    if (e.code !== 'ENOENT') log('accounts load failed', e.message);
  }
}

function saveAccounts() {
  if (!accountsDirty) return;
  accountsDirty = false;
  const out = {};
  for (const [code, a] of accounts) out[code] = { hash: a.hash, name: a.name, friends: [...a.friends], lastSeen: a.lastSeen };
  const tmp = ACCOUNTS_FILE + '.tmp';
  try {
    fs.writeFileSync(tmp, JSON.stringify(out));
    fs.renameSync(tmp, ACCOUNTS_FILE);
  } catch (e) {
    log('accounts save failed', e.message);
  }
}

const hashId = (id) => crypto.createHash('sha256').update(String(id)).digest('hex');
const validCode = (c) => typeof c === 'string' && /^[A-Z2-9]{8}$/.test(c);

function isMutual(a, b) {
  const A = accounts.get(a);
  const B = accounts.get(b);
  return !!(A && B && A.friends.has(b) && B.friends.has(a));
}

function stateOf(code) {
  const o = online.get(code);
  if (!o) return { online: false, s: 'offline' };
  const st = o.state || {};
  return { online: true, s: st.s === 'playing' ? 'playing' : 'idle', game: clean(st.game, 120), system: clean(st.system, 16) };
}

/** รายชื่อเพื่อนของคนนี้ พร้อมสถานะ (เห็นสถานะเฉพาะคนที่เป็นเพื่อนกันทั้งสองฝั่ง) */
function friendList(code) {
  const me = accounts.get(code);
  if (!me) return [];
  return [...me.friends].map((f) => {
    const acc = accounts.get(f);
    const mutual = isMutual(code, f);
    // ยังไม่เป็นเพื่อนกันทั้งสองฝั่ง: ไม่บอกชื่อ (กันคนสุ่มรหัสมาส่อง)
    const base = { code: f, name: acc && mutual ? acc.name : '', mutual };
    return mutual ? Object.assign(base, stateOf(f)) : Object.assign(base, { online: false, s: 'pending' });
  });
}

function pushFriends(code) {
  const o = online.get(code);
  if (o) send(o.sock, { op: 'friends', list: friendList(code) });
}

/** สถานะคนนี้เปลี่ยน: บอกเพื่อนที่ออนไลน์อยู่ทุกคน */
function notifyWatchers(code) {
  for (const [other] of online) {
    if (other === code) continue;
    const acc = accounts.get(other);
    if (acc && acc.friends.has(code)) pushFriends(other);
  }
}

/** ส่งคำขอเป็นเพื่อนที่ค้างอยู่ (มีคนเพิ่มเรา แต่เรายังไม่ได้เพิ่มเขา) */
function deliverRequests(code) {
  const o = online.get(code);
  const me = accounts.get(code);
  if (!o || !me) return;
  for (const [other, acc] of accounts) {
    if (other !== code && acc.friends.has(code) && !me.friends.has(other) && !(o.requested || new Set()).has(other)) {
      send(o.sock, { op: 'friend_request', from: other, name: acc.name });
      (o.requested = o.requested || new Set()).add(other);
    }
  }
}

function setFriends(code, list) {
  const me = accounts.get(code);
  if (!me || !Array.isArray(list)) return;
  const next = new Set(list.filter(validCode).filter((c) => c !== code).slice(0, MAX_FRIENDS));
  const added = [...next].filter((c) => !me.friends.has(c));
  me.friends = next;
  accountsDirty = true;
  pushFriends(code);
  // คนที่เราเพิ่งเพิ่ม: ส่งคำขอให้เขา (ถ้าออนไลน์) และอัปเดตรายชื่อของเขา
  for (const f of added) { deliverRequests(f); pushFriends(f); }
  notifyWatchers(code);
}

function handlePresence(sock, msg, leftover) {
  const code = clean(msg.code, 8).toUpperCase();
  if (!validCode(code) || !msg.id || String(msg.id).length < 16) return fail(sock, 'bad_request');
  const hash = hashId(msg.id);
  let acc = accounts.get(code);
  if (acc && acc.hash !== hash) {
    send(sock, { op: 'error', error: 'code_taken' });
    return sock.end();
  }
  if (!acc) {
    acc = { hash, name: '', friends: new Set(), lastSeen: Date.now() };
    accounts.set(code, acc);
  }
  acc.name = clean(msg.name, 24) || 'Player';
  acc.lastSeen = Date.now();
  accountsDirty = true;

  const old = online.get(code);
  if (old && old.sock !== sock) old.sock.destroy();
  const me = { sock, state: msg.state || { s: 'idle' }, inviteTimes: [] };
  online.set(code, me);
  sock.setTimeout(PRESENCE_IDLE_MS);
  sock.on('timeout', () => sock.destroy());
  send(sock, { op: 'hello', code });
  setFriends(code, msg.friends || []);
  deliverRequests(code);

  let buf = leftover && leftover.length ? Buffer.from(leftover) : Buffer.alloc(0);
  const handleLine = (line) => {
    let m;
    try { m = JSON.parse(line); } catch (e) { return; }
    switch (m.op) {
      case 'ping':
        return send(sock, { op: 'pong' });
      case 'status':
        me.state = m.state || { s: 'idle' };
        return notifyWatchers(code);
      case 'friends':
        return setFriends(code, m.friends);
      case 'invite': {
        const to = clean(m.to, 8).toUpperCase();
        const now = Date.now();
        me.inviteTimes = me.inviteTimes.filter((t) => now - t < 60 * 1000);
        if (me.inviteTimes.length >= INVITES_PER_MIN) return send(sock, { op: 'invite_reply', from: to, accept: false, reason: 'rate_limited' });
        me.inviteTimes.push(now);
        if (!isMutual(code, to)) return send(sock, { op: 'invite_reply', from: to, accept: false, reason: 'not_friends' });
        const target = online.get(to);
        if (!target) return send(sock, { op: 'invite_reply', from: to, accept: false, reason: 'offline' });
        return send(target.sock, {
          op: 'invite', from: code, name: acc.name, room: clean(m.room, 6),
          game: clean(m.game, 120), system: clean(m.system, 16),
        });
      }
      case 'invite_reply': {
        const to = clean(m.to, 8).toUpperCase();
        if (!isMutual(code, to)) return;
        const target = online.get(to);
        if (target) send(target.sock, { op: 'invite_reply', from: code, name: acc.name, accept: !!m.accept, reason: clean(m.reason, 32) });
        return;
      }
      default:
        return;
    }
  };
  const onData = (chunk) => {
    buf = Buffer.concat([buf, chunk]);
    let nl;
    while ((nl = buf.indexOf(10)) >= 0) {
      const line = buf.subarray(0, nl).toString('utf8');
      buf = buf.subarray(nl + 1);
      handleLine(line);
    }
    if (buf.length > 16384) sock.destroy();
  };
  sock.on('data', onData);
  if (buf.length) onData(Buffer.alloc(0));
  sock.on('close', () => {
    if (online.get(code) === me) {
      online.delete(code);
      acc.lastSeen = Date.now();
      accountsDirty = true;
      notifyWatchers(code);
    }
  });
  notifyWatchers(code);
}

loadAccounts();
setInterval(saveAccounts, 15 * 1000).unref();
process.on('SIGTERM', () => { accountsDirty = true; saveAccounts(); process.exit(0); });
process.on('SIGINT', () => { accountsDirty = true; saveAccounts(); process.exit(0); });

// ---------------------------------------------------------------------------
// WebSocket: ห่อการเชื่อมต่อให้ใช้เหมือน socket ธรรมดา (write / pipe / on('data') / setTimeout …)
// แอปส่งข้อมูลเป็นกรอบ binary ต่อกันเป็นสายข้อมูลเดียว ตัวกลางแกะกรอบออกแล้วทำงานเหมือน TCP ทุกอย่าง
// ---------------------------------------------------------------------------
class WsStream extends Duplex {
  constructor(raw, ip, leftover) {
    super({ allowHalfOpen: false });
    this.raw = raw;
    this.remoteAddress = ip;
    this.buf = Buffer.alloc(0);
    this.closing = false;
    raw.on('data', (d) => this._onRaw(d));
    raw.on('end', () => this.push(null));
    raw.on('close', () => this.destroy());
    raw.on('error', () => this.destroy());
    raw.on('timeout', () => this.emit('timeout'));
    if (leftover && leftover.length) this._onRaw(leftover);
  }

  _onRaw(d) {
    this.buf = this.buf.length ? Buffer.concat([this.buf, d]) : d;
    for (;;) {
      const b = this.buf;
      if (b.length < 2) return;
      const op = b[0] & 0x0f;
      const masked = (b[1] & 0x80) !== 0;
      let len = b[1] & 0x7f;
      let off = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) {
        if (b.length < 10) return;
        const big = b.readBigUInt64BE(2);
        if (big > BigInt(WS_MAX_FRAME)) return this.destroy();
        len = Number(big); off = 10;
      }
      if (len > WS_MAX_FRAME || !masked) return this.destroy(); // แอปต้อง mask ทุกกรอบ
      if (b.length < off + 4 + len) return;
      const mask = b.subarray(off, off + 4);
      const data = Buffer.allocUnsafe(len);
      for (let i = 0; i < len; i++) data[i] = b[off + 4 + i] ^ mask[i & 3];
      this.buf = b.subarray(off + 4 + len);
      if (op === 0x0 || op === 0x1 || op === 0x2) {
        if (len && !this.push(data)) this.raw.pause();
      } else if (op === 0x8) {
        this._frame(0x8, Buffer.alloc(0));
        this.raw.end();
        this.push(null);
        return;
      } else if (op === 0x9) {
        this._frame(0xA, data);
      }
    }
  }

  _frame(op, data, cb) {
    if (this.raw.destroyed) { if (cb) cb(); return; }
    const len = data.length;
    let head;
    if (len < 126) { head = Buffer.from([0x80 | op, len]); }
    else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | op; head[1] = 126; head.writeUInt16BE(len, 2); }
    else { head = Buffer.alloc(10); head[0] = 0x80 | op; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
    this.raw.cork();
    this.raw.write(head);
    this.raw.write(data, cb);
    this.raw.uncork();
  }

  _read() { this.raw.resume(); }
  _write(chunk, enc, cb) { this._frame(0x2, chunk, () => cb()); }
  _final(cb) { this._frame(0x8, Buffer.alloc(0)); this.raw.end(); cb(); }
  _destroy(err, cb) { this.raw.destroy(); cb(err); }
  setTimeout(ms) { this.raw.setTimeout(ms); return this; }
  setNoDelay(v) { this.raw.setNoDelay(v); return this; }
  setKeepAlive(a, b) { this.raw.setKeepAlive(a, b); return this; }
}

/** แยกว่าเป็น HTTP (WebSocket/เช็กสถานะ) หรือโปรโตคอลตรงของแอป */
function looksLikeHttp(buf) {
  const s = buf.subarray(0, 8).toString('latin1');
  return /^(GET|HEAD|POST|OPTIONS|PUT) /.test(s);
}

function handleHttp(raw, buf, socketIp) {
  const end = buf.indexOf('\r\n\r\n');
  if (end < 0) return false; // ยังได้หัวไม่ครบ
  const head = buf.subarray(0, end).toString('latin1').split('\r\n');
  const leftover = buf.subarray(end + 4);
  const headers = {};
  for (const line of head.slice(1)) {
    const i = line.indexOf(':');
    if (i > 0) headers[line.slice(0, i).trim().toLowerCase()] = line.slice(i + 1).trim();
  }
  const ip = (TRUST_PROXY && headers['x-forwarded-for'])
    ? headers['x-forwarded-for'].split(',')[0].trim() : socketIp;
  const key = headers['sec-websocket-key'];
  if ((headers.upgrade || '').toLowerCase() !== 'websocket' || !key) {
    // เปิดในเบราว์เซอร์ / ตัวเช็กของโฮสต์ / ตัวปลุกเซิร์ฟเวอร์ (cron-job.org)
    const body = 'RetroPocket relay OK\n';
    raw.end('HTTP/1.1 200 OK\r\nContent-Type: text/plain; charset=utf-8\r\n' +
      `Content-Length: ${Buffer.byteLength(body)}\r\nConnection: close\r\n\r\n` + (head[0].startsWith('HEAD') ? '' : body));
    return true;
  }
  const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
  raw.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`);
  raw.setTimeout(0);
  handleConnection(new WsStream(raw, ip, leftover), ip);
  return true;
}

const server = net.createServer((raw) => {
  raw.on('error', () => raw.destroy());
  raw.setTimeout(HANDSHAKE_TIMEOUT_MS);
  raw.once('timeout', () => { if (!raw.handedOff) raw.destroy(); });
  let first = Buffer.alloc(0);
  const sniff = (chunk) => {
    first = Buffer.concat([first, chunk]);
    if (first.length < 4 && first.indexOf(10) < 0) return;
    if (looksLikeHttp(first)) {
      if (first.length > 16384) return raw.destroy();
      if (!handleHttp(raw, first, raw.remoteAddress || '?')) return; // รอหัวที่เหลือ
      raw.handedOff = true;
      raw.removeListener('data', sniff);
      return;
    }
    // โปรโตคอลตรงของแอป: คืนไบต์ที่อ่านไปแล้วให้ตัวจัดการ
    raw.handedOff = true;
    raw.removeListener('data', sniff);
    handleConnection(raw, raw.remoteAddress || '?', first);
  };
  raw.on('data', sniff);
});

/** การเชื่อมต่อหนึ่งสาย (TCP ตรง หรือ WebSocket ที่แกะแล้ว) */
function handleConnection(sock, ip, initial) {
  const count = (connPerIp.get(ip) || 0) + 1;
  connPerIp.set(ip, count);
  sock.on('close', () => {
    const c = (connPerIp.get(ip) || 1) - 1;
    if (c <= 0) connPerIp.delete(ip); else connPerIp.set(ip, c);
  });
  sock.on('error', () => sock.destroy());
  if (count > MAX_CONN_PER_IP) return sock.destroy();

  sock.setNoDelay(true);
  sock.setKeepAlive(true, 15000);
  sock.setTimeout(HANDSHAKE_TIMEOUT_MS);
  sock.on('timeout', () => {
    // ระหว่างรอเพื่อน เจ้าบ้านไม่ได้ส่งอะไรมา ไม่ถือว่าหลุด
    if (!sock.isWaitingHost) sock.destroy();
  });

  let buf = Buffer.alloc(0);
  const onData = (chunk) => {
    buf = Buffer.concat([buf, chunk]);
    const nl = buf.indexOf(10);
    if (nl < 0) {
      if (buf.length > 4096) sock.destroy();
      return;
    }
    sock.removeListener('data', onData);
    sock.pause();
    const line = buf.subarray(0, nl).toString('utf8');
    const leftover = buf.subarray(nl + 1);
    let msg;
    try { msg = JSON.parse(line); } catch (e) { return fail(sock, 'bad_request'); }
    if (!msg || msg.app !== 'retropocket') return fail(sock, 'bad_request');
    sock.resume();
    switch (msg.op) {
      case 'host':
        sock.isWaitingHost = true;
        sock.setTimeout(0);
        sock.once('paired', () => { sock.isWaitingHost = false; });
        return handleHost(sock, msg, leftover);
      case 'join':
        return handleJoin(sock, msg, leftover);
      case 'info':
        return handleInfo(sock, msg);
      case 'presence':
        return handlePresence(sock, msg, leftover);
      default:
        return fail(sock, 'bad_request');
    }
  };
  sock.on('data', onData);
  if (initial && initial.length) onData(initial);
}

// ลบห้องเก่าที่ไม่มีใครใช้แล้ว
setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) {
    if (!room.waiting && !room.session && now - room.touched > ROOM_IDLE_MS) {
      rooms.delete(code);
      log('room closed', code);
    }
  }
  for (const [ip, list] of joinAttempts) {
    if (!list.length || now - list[list.length - 1] > 60 * 1000) joinAttempts.delete(ip);
  }
}, 30 * 1000).unref();

// รายงานสถานะทุก 10 นาที
setInterval(() => {
  let playing = 0;
  for (const r of rooms.values()) if (r.session) playing++;
  log(`status: rooms=${rooms.size} playing=${playing} paired_total=${pairedTotal} online=${online.size} accounts=${accounts.size}`);
}, 10 * 60 * 1000).unref();

server.on('error', (e) => { log('server error', e.message); process.exit(1); });
server.listen(PORT, () => log(`RetroPocket relay listening on port ${PORT}`));

module.exports = { server, rooms };
