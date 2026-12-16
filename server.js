// Kriegskrieger – Online-Server (liefert das Spiel aus und verbindet die Spieler)
// Start: npm install && npm start   (Render: Web Service, Start-Befehl "npm start")
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const INDEX = path.join(__dirname, 'index.html');

const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200); return res.end('ok'); }
  fs.readFile(INDEX, (err, data) => {
    if (err) { res.writeHead(500); return res.end('index.html fehlt'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' }); res.end(data);
  });
});
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 4 * 1024 * 1024 });

const COLORS = ['#3d8bfd', '#e5484d', '#30a46c', '#f5a524', '#8e4ec6', '#12a594', '#e93d82', '#a18072'];
const MAX = 8;
const rooms = new Map(); // code -> room
let nextId = 1;
const code4 = () => { const A = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; let c; do { c = ''; for (let i = 0; i < 4; i++) c += A[(Math.random() * A.length) | 0]; } while (rooms.has(c)); return c; };
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const pub = (r) => ({ code: r.code, name: r.name, pub: r.pub, host: r.host, started: r.started, players: r.players.map((p) => ({ id: p.id, name: p.name, color: p.color, c: p.c })) });
const roomUpdate = (r) => r.players.forEach((p) => send(p.ws, { t: 'room', room: pub(r) }));
const clean = (s, n) => String(s || '').replace(/[<>]/g, '').trim().slice(0, n);

function leave(ws) {
  const r = ws.room; if (!r) return; ws.room = null;
  r.players = r.players.filter((p) => p.ws !== ws);
  if (r.host === ws.id || !r.players.length) {
    rooms.delete(r.code);
    r.players.forEach((p) => { p.ws.room = null; send(p.ws, { t: 'closed', msg: 'Der Host hat den Raum verlassen' }); });
  } else {
    const h = r.players.find((p) => p.id === r.host); if (h) send(h.ws, { t: 'gone', id: ws.id });
    if (!r.started) roomUpdate(r);
  }
}
function join(ws, r, name) {
  if (r.players.length >= MAX) return send(ws, { t: 'err', msg: 'Raum ist voll' });
  if (r.started) return send(ws, { t: 'err', msg: 'Das Spiel läuft schon' });
  leave(ws);
  const used = new Set(r.players.map((p) => p.color));
  r.players.push({ id: ws.id, ws, name: clean(name, 16) || 'Spieler', color: COLORS.find((c) => !used.has(c)) || COLORS[0], c: -1 });
  ws.room = r; roomUpdate(r);
}

wss.on('connection', (ws) => {
  ws.id = 'p' + nextId++; ws.isAlive = true; ws.on('pong', () => (ws.isAlive = true));
  send(ws, { t: 'hello', id: ws.id });
  ws.on('message', (buf) => {
    let m; try { m = JSON.parse(buf); } catch (e) { return; }
    const r = ws.room;
    switch (m.t) {
      case 'list': send(ws, { t: 'rooms', list: [...rooms.values()].filter((x) => x.pub && !x.started).slice(0, 30).map((x) => ({ code: x.code, name: x.name, n: x.players.length, max: MAX })) }); break;
      case 'create': { const nr = { code: code4(), name: clean(m.name, 24) || 'Raum', pub: !!m.pub, host: ws.id, started: false, players: [] }; rooms.set(nr.code, nr); join(ws, nr, m.player); break; }
      case 'join': { const x = rooms.get(String(m.code || '').toUpperCase()); if (!x) send(ws, { t: 'err', msg: 'Kein Raum mit diesem Code' }); else join(ws, x, m.player); break; }
      case 'pick': {
        if (!r || r.started) return; const c = m.c | 0;
        if (r.players.some((p) => p.c === c && p.ws !== ws)) return send(ws, { t: 'err', msg: 'Dieses Land hat schon ein anderer Spieler' });
        const me = r.players.find((p) => p.ws === ws); if (me) me.c = c; roomUpdate(r); break;
      }
      case 'started': if (r && r.host === ws.id) r.started = true; break;
      case 'leave': leave(ws); break;
      // Spieler -> Host
      case 'act': if (r && r.started) { const h = r.players.find((p) => p.id === r.host); if (h && h.ws !== ws) send(h.ws, { t: 'act', from: ws.id, a: m.a }); } break;
      // Host -> alle anderen
      case 'cast': if (r && r.host === ws.id) { const s = JSON.stringify({ t: 'cast', m: m.m }); r.players.forEach((p) => { if (p.ws !== ws && p.ws.readyState === 1) p.ws.send(s); }); } break;
    }
  });
  ws.on('close', () => leave(ws));
});
// tote Verbindungen aufraeumen
setInterval(() => wss.clients.forEach((ws) => { if (!ws.isAlive) return ws.terminate(); ws.isAlive = false; ws.ping(); }), 30000);
server.listen(PORT, () => console.log('Kriegskrieger laeuft auf Port ' + PORT));
