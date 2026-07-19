const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const PUBLIC_DIR = path.join(__dirname, 'public');

// ---------- статика ----------
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.png': 'image/png',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
};

const server = http.createServer((req, res) => {
  let urlPath = req.url.split('?')[0];
  if (urlPath === '/') urlPath = '/index.html';
  const filePath = path.join(PUBLIC_DIR, path.normalize(urlPath));
  if (!filePath.startsWith(PUBLIC_DIR)) {
    res.writeHead(403);
    return res.end();
  }
  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      return res.end('Not found');
    }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(filePath)] || 'application/octet-stream' });
    res.end(data);
  });
});

// ---------- игровое состояние (всё в памяти) ----------
// Код комнаты: без похожих символов (0/O, 1/I/L)
const CODE_ALPHABET = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
const rooms = new Map(); // code -> room

function makeCode() {
  for (let attempt = 0; attempt < 100; attempt++) {
    let code = '';
    for (let i = 0; i < 3; i++) {
      code += CODE_ALPHABET[crypto.randomInt(CODE_ALPHABET.length)];
    }
    if (!rooms.has(code)) return code;
  }
  return null;
}

function makeRoom() {
  const code = makeCode();
  if (!code) return null;
  const room = {
    code,
    players: [], // {id, ws, connected, word}
    phase: 'waiting', // waiting | playing | won
    history: [], // [[словоИгрока0, словоИгрока1], ...]
    usedWords: new Set(),
    winWord: null,
    rounds: 0,
    lastActive: Date.now(),
  };
  rooms.set(code, room);
  return room;
}

function normalizeWord(raw) {
  return String(raw || '')
    .replace(/\s+/g, ' ')
    .trim()
    .toUpperCase()
    .replace(/Ё/g, 'Е')
    .slice(0, 30);
}

function resetGame(room) {
  room.phase = room.players.length === 2 ? 'playing' : 'waiting';
  room.history = [];
  room.usedWords = new Set();
  room.winWord = null;
  room.rounds = 0;
  for (const p of room.players) p.word = null;
}

function stateFor(room, player) {
  const opponent = room.players.find((p) => p !== player);
  return {
    type: 'state',
    code: room.code,
    phase: room.phase,
    round: room.history.length + 1,
    history: room.history,
    slot: room.players.indexOf(player),
    mySubmitted: player.word !== null,
    oppSubmitted: !!(opponent && opponent.word !== null),
    oppConnected: !!(opponent && opponent.connected),
    hasOpponent: !!opponent,
    winWord: room.winWord,
    rounds: room.rounds,
  };
}

function broadcast(room) {
  room.lastActive = Date.now();
  for (const p of room.players) {
    if (p.connected && p.ws.readyState === p.ws.OPEN) {
      p.ws.send(JSON.stringify(stateFor(room, p)));
    }
  }
}

function sendError(ws, message) {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify({ type: 'error', message }));
}

function leaveRoom(player) {
  const room = player.room;
  if (!room) return;
  const idx = room.players.indexOf(player);
  if (idx !== -1) room.players.splice(idx, 1);
  player.room = null;
  if (room.players.length === 0) {
    rooms.delete(room.code);
  } else {
    // партия вдвоём — без второго игрока откатываемся в ожидание
    resetGame(room);
    broadcast(room);
  }
}

// ---------- websocket ----------
const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  let player = null; // {id, ws, connected, word, room}

  ws.on('message', (data) => {
    let msg;
    try {
      msg = JSON.parse(data);
    } catch {
      return;
    }

    switch (msg.type) {
      case 'create': {
        if (player) leaveRoom(player);
        const room = makeRoom();
        if (!room) return sendError(ws, 'Не получилось создать комнату, попробуйте ещё раз');
        player = { id: crypto.randomUUID(), ws, connected: true, word: null, room };
        room.players.push(player);
        ws.send(JSON.stringify({ type: 'joined', code: room.code, playerId: player.id }));
        broadcast(room);
        break;
      }

      case 'join': {
        const code = String(msg.code || '').trim().toUpperCase();
        const room = rooms.get(code);
        if (!room) return sendError(ws, 'Комната не найдена. Проверьте код.');
        if (room.players.filter((p) => true).length >= 2) return sendError(ws, 'В комнате уже два игрока.');
        if (player) leaveRoom(player);
        player = { id: crypto.randomUUID(), ws, connected: true, word: null, room };
        room.players.push(player);
        if (room.players.length === 2 && room.phase === 'waiting') room.phase = 'playing';
        ws.send(JSON.stringify({ type: 'joined', code: room.code, playerId: player.id }));
        broadcast(room);
        break;
      }

      case 'rejoin': {
        const room = rooms.get(String(msg.code || '').toUpperCase());
        const existing = room && room.players.find((p) => p.id === msg.playerId);
        if (!existing) return sendError(ws, 'Сессия не найдена');
        try { if (existing.ws !== ws) existing.ws.close(); } catch {}
        existing.ws = ws;
        existing.connected = true;
        player = existing;
        ws.send(JSON.stringify({ type: 'joined', code: room.code, playerId: player.id }));
        broadcast(room);
        break;
      }

      case 'word': {
        const room = player && player.room;
        if (!room || room.phase !== 'playing') return;
        const word = normalizeWord(msg.word);
        if (!word) return sendError(ws, 'Введите слово');
        if (room.usedWords.has(word)) return sendError(ws, 'Это слово уже было — придумайте новое');
        if (player.word !== null) return; // уже нажал «Готово» в этом раунде
        player.word = word;

        const [p0, p1] = room.players;
        if (p0 && p1 && p0.word !== null && p1.word !== null) {
          if (p0.word === p1.word) {
            room.phase = 'won';
            room.winWord = p0.word;
            room.rounds = room.history.length + 1;
          } else {
            room.history.push([p0.word, p1.word]);
            room.usedWords.add(p0.word);
            room.usedWords.add(p1.word);
            p0.word = null;
            p1.word = null;
          }
        }
        broadcast(room);
        break;
      }

      case 'restart': {
        const room = player && player.room;
        if (!room || room.phase !== 'won') return;
        resetGame(room);
        broadcast(room);
        break;
      }

      case 'leave': {
        if (player) leaveRoom(player);
        player = null;
        break;
      }
    }
  });

  ws.on('close', () => {
    if (!player) return;
    player.connected = false;
    // слот остаётся 10 минут — игрок может вернуться по playerId (rejoin)
    if (player.room) broadcast(player.room);
  });
});

// уборка: комнаты, где все офлайн дольше 10 минут
setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) {
    const anyoneOnline = room.players.some((p) => p.connected);
    if (!anyoneOnline && now - room.lastActive > 10 * 60 * 1000) rooms.delete(code);
  }
}, 60 * 1000);

server.listen(PORT, () => {
  console.log(`Сервер запущен: http://localhost:${PORT}`);
});
