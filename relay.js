// Servidor de salas de Yidisis Chronicles.
// Reparte códigos de sala y reenvía los mensajes entre el anfitrión (id 1) y los jugadores.
// Sin dependencias: Node 18 o superior.
'use strict';
const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const MAX_IN_ROOM = 7;            // anfitrión + 6
const MAX_FRAME = 4 * 1024 * 1024;
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

const rooms = new Map();          // código -> {host, clients: Map(id -> conn), locked}

// ---------------- WebSocket mínimo ----------------
function accept(req, socket) {
  const key = req.headers['sec-websocket-key'];
  if (!key) { socket.destroy(); return null; }
  const hash = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
               'Sec-WebSocket-Accept: ' + hash + '\r\n\r\n');
  socket.setNoDelay(true);
  const conn = { socket, buf: Buffer.alloc(0), frags: [], fragOp: 0, alive: true, room: null, id: 0, closed: false };
  socket.on('data', (d) => onData(conn, d));
  socket.on('close', () => onClose(conn));
  socket.on('error', () => onClose(conn));
  return conn;
}

function sendFrame(conn, op, payload) {
  if (conn.closed) return;
  const len = payload.length;
  let head;
  if (len < 126) { head = Buffer.alloc(2); head[1] = len; }
  else if (len < 65536) { head = Buffer.alloc(4); head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  head[0] = 0x80 | op;
  conn.socket.write(Buffer.concat([head, payload]));
}
const sendJSON = (conn, obj) => sendFrame(conn, 1, Buffer.from(JSON.stringify(obj)));
const sendBin = (conn, buf) => sendFrame(conn, 2, buf);

function closeConn(conn) {
  if (conn.closed) return;
  try { sendFrame(conn, 8, Buffer.alloc(0)); } catch (e) {}
  conn.socket.end();
  onClose(conn);
}

function onData(conn, data) {
  conn.buf = Buffer.concat([conn.buf, data]);
  while (conn.buf.length >= 2) {
    const b0 = conn.buf[0], b1 = conn.buf[1];
    const fin = (b0 & 0x80) !== 0, op = b0 & 0x0f, masked = (b1 & 0x80) !== 0;
    let len = b1 & 0x7f, off = 2;
    if (len === 126) { if (conn.buf.length < 4) return; len = conn.buf.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (conn.buf.length < 10) return; len = Number(conn.buf.readBigUInt64BE(2)); off = 10; }
    if (len > MAX_FRAME) { closeConn(conn); return; }
    const need = off + (masked ? 4 : 0) + len;
    if (conn.buf.length < need) return;
    let payload = conn.buf.subarray(off + (masked ? 4 : 0), need);
    if (masked) {
      const mask = conn.buf.subarray(off, off + 4);
      const out = Buffer.allocUnsafe(len);
      for (let i = 0; i < len; i++) out[i] = payload[i] ^ mask[i & 3];
      payload = out;
    } else payload = Buffer.from(payload);
    conn.buf = conn.buf.subarray(need);
    conn.alive = true;
    if (op === 8) { closeConn(conn); return; }
    if (op === 9) { sendFrame(conn, 10, payload); continue; }
    if (op === 10) continue;
    if (op === 0) {
      conn.frags.push(payload);
      if (!fin) continue;
      payload = Buffer.concat(conn.frags); conn.frags = [];
      onMessage(conn, conn.fragOp, payload);
    } else if (!fin) { conn.fragOp = op; conn.frags = [payload]; }
    else onMessage(conn, op, payload);
  }
}

// ---------------- Salas ----------------
function newCode() {
  for (;;) {
    let c = '';
    for (let i = 0; i < 4; i++) c += CODE_CHARS[crypto.randomInt(CODE_CHARS.length)];
    if (!rooms.has(c)) return c;
  }
}

function newPeerId(room) {
  for (;;) {
    const id = crypto.randomInt(2, 2147483647);
    if (!room.clients.has(id)) return id;
  }
}

function onMessage(conn, op, payload) {
  if (op === 1) {
    let msg;
    try { msg = JSON.parse(payload.toString()); } catch (e) { return; }
    if (msg.op === 'host' && !conn.room) {
      const code = newCode();
      rooms.set(code, { host: conn, clients: new Map(), locked: false });
      conn.room = code; conn.id = 1;
      sendJSON(conn, { op: 'hosted', code, id: 1 });
    } else if (msg.op === 'join' && !conn.room) {
      const code = String(msg.code || '').toUpperCase().trim();
      const room = rooms.get(code);
      if (!room) { sendJSON(conn, { op: 'error', reason: 'no_room' }); closeConn(conn); return; }
      if (room.locked) { sendJSON(conn, { op: 'error', reason: 'locked' }); closeConn(conn); return; }
      if (room.clients.size + 1 >= MAX_IN_ROOM) { sendJSON(conn, { op: 'error', reason: 'full' }); closeConn(conn); return; }
      const id = newPeerId(room);
      room.clients.set(id, conn);
      conn.room = code; conn.id = id;
      sendJSON(conn, { op: 'joined', id });
      sendJSON(room.host, { op: 'peer_connected', id });
    } else if (msg.op === 'lock' && conn.id === 1) {
      const room = rooms.get(conn.room); if (room) room.locked = !!msg.value;
    } else if (msg.op === 'kick' && conn.id === 1) {
      const room = rooms.get(conn.room);
      const c = room && room.clients.get(Number(msg.id));
      if (c) closeConn(c);
    }
    // 'ping' u otros: solo mantienen viva la conexión
    return;
  }
  if (op !== 2 || !conn.room || payload.length < 6) return;
  const room = rooms.get(conn.room);
  if (!room) return;
  if (conn.id === 1) {
    // Anfitrión: [destino int32][canal][modo][datos] -> a los jugadores con origen 1
    const target = payload.readInt32LE(0);
    const out = Buffer.from(payload); out.writeInt32LE(1, 0);
    if (target > 0) { const c = room.clients.get(target); if (c) sendBin(c, out); }
    else for (const [id, c] of room.clients) if (target === 0 || -target !== id) sendBin(c, out);
  } else {
    // Jugador: todo va al anfitrión, con el id de origen
    const out = Buffer.from(payload); out.writeInt32LE(conn.id, 0);
    sendBin(room.host, out);
  }
}

function onClose(conn) {
  if (conn.closed) return;
  conn.closed = true;
  const room = conn.room && rooms.get(conn.room);
  if (!room) return;
  if (conn.id === 1) {
    rooms.delete(conn.room);
    for (const c of room.clients.values()) { sendJSON(c, { op: 'room_closed' }); closeConn(c); }
  } else if (room.clients.get(conn.id) === conn) {
    room.clients.delete(conn.id);
    sendJSON(room.host, { op: 'peer_disconnected', id: conn.id });
  }
}

// ---------------- HTTP ----------------
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8', 'Access-Control-Allow-Origin': '*' });
  res.end('Yidisis Chronicles · servidor de salas activo. Salas abiertas: ' + rooms.size + '\n');
});
server.on('upgrade', (req, socket) => { accept(req, socket); });

// Comprueba conexiones muertas cada 30 s
setInterval(() => {
  for (const room of rooms.values()) {
    for (const c of [room.host, ...room.clients.values()]) {
      if (!c.alive) { c.socket.destroy(); onClose(c); continue; }
      c.alive = false;
      sendFrame(c, 9, Buffer.alloc(0));
    }
  }
}, 30000);

server.listen(PORT, () => console.log('Servidor de salas escuchando en el puerto ' + PORT));
