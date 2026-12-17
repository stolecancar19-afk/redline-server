// Redline GP – Mehrspieler-Server
// Verwaltet Räume (bis 8 Spieler) und leitet die Positionen der Autos weiter.
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX_PLAYERS = 8;
const NAME_OK = /^[a-z0-9][a-z0-9_.-]{0,47}$/;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8', 'access-control-allow-origin': '*' });
  res.end('Redline GP Server läuft. Spieler online: ' + wss.clients.size);
});
const wss = new WebSocketServer({ server, maxPayload: 8 * 1024 });
const rooms = new Map(); // Raumname -> Map(id -> { ws, data })
let seq = 0;

function send(ws, msg) { if (ws.readyState === 1) ws.send(JSON.stringify(msg)); }
function broadcast(name, msg, except) {
  const room = rooms.get(name); if (!room) return;
  const text = JSON.stringify(msg);
  for (const [id, p] of room) if (id !== except && p.ws.readyState === 1) p.ws.send(text);
}
function leave(ws, name) {
  const room = rooms.get(name); if (!room || !room.has(ws.id)) return;
  room.delete(ws.id); ws.rooms.delete(name);
  if (room.size === 0) rooms.delete(name); else broadcast(name, { t: 'l', room: name, id: ws.id });
}

wss.on('connection', ws => {
  ws.id = (Date.now().toString(36) + (seq++).toString(36) + Math.random().toString(36).slice(2, 5)).slice(-12);
  ws.rooms = new Set(); ws.alive = true; ws.budget = 60; ws.last = Date.now();
  send(ws, { t: 'hello', id: ws.id });
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    const now = Date.now();                       // einfache Bremse gegen Spam
    ws.budget = Math.min(60, ws.budget + (now - ws.last) * 0.06); ws.last = now;
    if (ws.budget < 1) return; ws.budget--;
    let m; try { m = JSON.parse(raw); } catch { return; }
    const name = typeof m.room === 'string' && NAME_OK.test(m.room) ? m.room : null;
    if (!name) return;
    if (m.t === 'join') {
      if (ws.rooms.has(name) || ws.rooms.size >= 4) return;
      let room = rooms.get(name); if (!room) { room = new Map(); rooms.set(name, room); }
      const limit = name === 'lobby' ? 1000 : MAX_PLAYERS;
      if (room.size >= limit) { send(ws, { t: 'full', room: name }); return; }
      room.set(ws.id, { ws, data: {} }); ws.rooms.add(name);
      send(ws, { t: 'list', room: name, peers: [...room].map(([id, p]) => ({ id, data: p.data })) });
      broadcast(name, { t: 'j', room: name, id: ws.id, data: {} }, ws.id);
    } else if (m.t === 'p') {
      const room = rooms.get(name); if (!room || !room.has(ws.id)) return;
      const data = m.data && typeof m.data === 'object' ? m.data : {};
      if (JSON.stringify(data).length > 4096) return;
      room.get(ws.id).data = data;
      broadcast(name, { t: 'u', room: name, id: ws.id, data }, ws.id);
    } else if (m.t === 'leave') {
      leave(ws, name);
    }
  });
  ws.on('close', () => { for (const n of [...ws.rooms]) leave(ws, n); });
});

// tote Verbindungen aufräumen
setInterval(() => {
  for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); }
}, 30000);

server.listen(PORT, () => console.log('Redline GP Server läuft auf Port ' + PORT));
