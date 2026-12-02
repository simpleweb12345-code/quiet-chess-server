// Quiet Chess matchmaking server. No dependencies. Run: node server.js
// Needs Node 16+. Deploy anywhere that supports WebSockets (Render, Fly.io, Railway, a VPS)
// and put it behind HTTPS/WSS for production.
const http = require('http'), crypto = require('crypto');
const PORT = process.env.PORT || 8080;
const queue = [];

const clients = new Set();
const srv = http.createServer((q, r) => {
  if (q.url === '/stats') {
    let paired = 0; clients.forEach(c => { if (c.opp) paired++; });
    r.writeHead(200, { 'content-type': 'application/json', 'access-control-allow-origin': '*' });
    return r.end(JSON.stringify({ games: Math.floor(paired / 2), players: clients.size, searching: queue.length }));
  }
  r.writeHead(200, { 'content-type': 'text/plain' }); r.end('Quiet Chess matchmaking server');
});

function frame(str) {
  const p = Buffer.from(str), n = p.length; let h;
  if (n < 126) h = Buffer.from([0x81, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x81; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x81; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, p]);
}
function parse(c) {
  const b = c.buf; if (b.length < 2) return null;
  const op = b[0] & 15; let n = b[1] & 127, o = 2;
  if (n === 126) { if (b.length < 4) return null; n = b.readUInt16BE(2); o = 4; }
  else if (n === 127) { if (b.length < 10) return null; n = Number(b.readBigUInt64BE(2)); o = 10; }
  if (n > 65536) { c.sock.destroy(); return null; }
  const masked = b[1] & 128, need = o + (masked ? 4 : 0) + n;
  if (b.length < need) return null;
  const data = Buffer.from(b.subarray(o + (masked ? 4 : 0), need));
  if (masked) { const m = b.subarray(o, o + 4); for (let i = 0; i < n; i++) data[i] ^= m[i & 3]; }
  c.buf = b.subarray(need);
  return { op, data };
}

function dequeue(c) { const i = queue.indexOf(c); if (i >= 0) queue.splice(i, 1); }
function drop(c) {
  dequeue(c);
  if (c.opp) { c.opp.send({ t: 'left' }); c.opp.opp = null; c.opp = null; }
}
function pair(a, b) {
  const aw = Math.random() < 0.5;
  a.opp = b; b.opp = a;
  const info = x => ({ name: x.info.name, elo: x.info.elo, rd: x.info.rd });
  a.send({ t: 'match', color: aw ? 'w' : 'b', opp: info(b), tc: a.info.tc });
  b.send({ t: 'match', color: aw ? 'b' : 'w', opp: info(a), tc: b.info.tc });
}
// Players are paired when ratings are close; the allowed gap widens the longer they wait.
function tryMatch() {
  const now = Date.now();
  for (let i = 0; i < queue.length; i++) {
    for (let j = i + 1; j < queue.length; j++) {
      const a = queue[i], b = queue[j];
      if (a.info.tc !== b.info.tc) continue;
      const waited = Math.max(now - a.info.since, now - b.info.since) / 1000;
      if (Math.abs(a.info.elo - b.info.elo) <= 100 + 40 * waited) {
        queue.splice(j, 1); queue.splice(i, 1); pair(a, b); i--; break;
      }
    }
  }
}
setInterval(tryMatch, 1000);

const int = v => Number.isInteger(v) && v >= 0 && v < 64;
function onMsg(c, o) {
  if (!o || typeof o !== 'object') return;
  if (o.t === 'find' && !c.opp && !queue.includes(c)) {
    c.info = { elo: Math.max(100, Math.min(4000, +o.elo || 500)), rd: Math.max(30, Math.min(350, +o.rd || 250)),
      name: String(o.name || 'Guest').replace(/[<>&"']/g, '').slice(0, 16), tc: String(o.tc || '10|0').slice(0, 8), since: Date.now() };
    queue.push(c); tryMatch();
  } else if (o.t === 'cancel') dequeue(c);
  else if (c.opp) {
    if (o.t === 'move' && o.m && int(o.m.f) && int(o.m.t))
      c.opp.send({ t: 'move', m: { f: o.m.f, t: o.m.t, pro: !!o.m.pro, pp: 'QRBN'.includes(o.m.pp) ? o.m.pp : 'Q', ep: !!o.m.ep, cs: o.m.cs === 1 ? 1 : o.m.cs === -1 ? -1 : 0, dbl: !!o.m.dbl } });
    else if (['resign', 'timeout', 'draw', 'accept', 'decline'].includes(o.t)) c.opp.send({ t: o.t });
  }
}

srv.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) return sock.destroy();
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' +
    crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64') + '\r\n\r\n');
  const c = { sock, buf: Buffer.alloc(0), opp: null, info: null, send: o => { if (!sock.destroyed) sock.write(frame(JSON.stringify(o))); } };
  sock.on('data', d => {
    c.buf = Buffer.concat([c.buf, d]);
    let f;
    while ((f = parse(c)) !== null) {
      if (f.op === 8) { sock.end(); return; }
      if (f.op === 9) { const p = Buffer.from([0x8a, 0]); sock.write(p); continue; }
      if (f.op === 1) { try { onMsg(c, JSON.parse(f.data.toString())); } catch (e) {} }
    }
  });
  clients.add(c);
  sock.on('close', () => { clients.delete(c); drop(c); });
  sock.on('error', () => sock.destroy());
});
srv.listen(PORT, () => console.log('Matchmaking server on port ' + PORT));
