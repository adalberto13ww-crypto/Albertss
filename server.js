// Block Dash 3D - servidor online (salas + sincronização em tempo real)
// Uso: npm install && npm start  ->  abra http://localhost:3000
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const JOIN_MS = 10000;   // tempo (ms) entre a criação da sala e o início da partida
const CUTOFF_MS = 4200;  // ninguém entra nos últimos 4,2s (tempo da tela do mapa no cliente)
const MAX = 8;           // jogadores por sala (vagas vazias viram bots)

const server = http.createServer((req, res) => {
  fs.readFile(path.join(__dirname, 'index.html'), (err, data) => {
    if (err) { res.writeHead(500); return res.end('index.html não encontrado'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });
const rooms = new Map();
let roomId = 0;

const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const broadcast = (room, o, except) => {
  const raw = JSON.stringify(o);
  room.players.forEach(p => { if (p.ws !== except && p.ws.readyState === 1) p.ws.send(raw); });
};

function join(ws, m) {
  leave(ws);
  const now = Date.now();
  // Quem aperta depois entra na sala já criada (se ainda estiver aberta); senão cria uma nova
  let room = [...rooms.values()].find(r => r.startAt - CUTOFF_MS > now && r.players.length < MAX);
  if (!room) {
    room = { id: ++roomId, startAt: now + JOIN_MS, seed: (Math.random() * 4294967296) >>> 0, players: [], host: -1 };
    rooms.set(room.id, room);
  }
  let slot = 0;
  while (room.players.some(p => p.slot === slot)) slot++;
  const skin = m.skin === 'box' ? 'box' : '';
  ws.room = room; ws.slot = slot;
  room.players.push({ slot, skin, ws });
  if (room.host < 0) room.host = slot; // o host controla os bots da partida
  send(ws, {
    t: 'room', me: slot, host: room.host, seed: room.seed, startAt: room.startAt,
    players: room.players.map(p => ({ slot: p.slot, skin: p.skin }))
  });
  broadcast(room, { t: 'pj', slot, skin }, ws);
}

function leave(ws) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  room.players = room.players.filter(p => p.ws !== ws);
  if (!room.players.length) { rooms.delete(room.id); return; }
  broadcast(room, { t: 'l', id: ws.slot });
  if (room.host === ws.slot) {
    room.host = Math.min(...room.players.map(p => p.slot));
    broadcast(room, { t: 'host', id: room.host });
  }
}

wss.on('connection', ws => {
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (_) { return; }
    if (!m || typeof m.t !== 'string') return;
    if (m.t === 'ping') return send(ws, { t: 'pong', c: m.c, s: Date.now() });
    if (m.t === 'join') return join(ws, m);
    if (m.t === 'leave') return leave(ws);
    const room = ws.room;
    if (!room) return;
    if (m.t === 's' || m.t === 'p' || m.t === 'd') m.id = ws.slot;   // estado, soco, morte: do próprio jogador
    else if (m.t === 'b') { if (ws.slot !== room.host) return; }     // bots: só o host envia
    else if (m.t !== 'h') return;                                    // hit (soco acertou alguém)
    broadcast(room, m, ws);
  });
  ws.on('close', () => leave(ws));
  ws.on('error', () => {});
});

setInterval(() => {
  wss.clients.forEach(ws => {
    if (!ws.alive) return ws.terminate();
    ws.alive = false; ws.ping();
  });
}, 15000);

server.listen(PORT, () => console.log('Block Dash 3D online em http://localhost:' + PORT));
