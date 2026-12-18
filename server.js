const http = require('http');
const WebSocket = require('ws');

const PORT = process.env.PORT || 3000;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('Serveur relais WebSocket actif\n');
});

const wss = new WebSocket.Server({ server });
const rooms = new Map(); // roomCode -> Set<WebSocket>
const roomWorldDiffs = new Map(); // roomCode -> Map<coordKey, { action, x, y, z, blockType? }>
const roomPlayerStates = new Map(); // roomCode -> Map<sender, payload>
const roomSplats = new Map(); // roomCode -> Array<{ kind, x, y, z }>
const roomAnimals = new Map(); // roomCode -> Map<animalIndex, { state, holder }>

function getRoomDiffs(room) {
  if (!roomWorldDiffs.has(room)) roomWorldDiffs.set(room, new Map());
  return roomWorldDiffs.get(room);
}

function getRoomPlayers(room) {
  if (!roomPlayerStates.has(room)) roomPlayerStates.set(room, new Map());
  return roomPlayerStates.get(room);
}

function getRoomSplats(room) {
  if (!roomSplats.has(room)) roomSplats.set(room, []);
  return roomSplats.get(room);
}

function getRoomAnimals(room) {
  if (!roomAnimals.has(room)) roomAnimals.set(room, new Map());
  return roomAnimals.get(room);
}

function cleanupRoomIfEmpty(room) {
  const clients = rooms.get(room);
  if (!clients || clients.size === 0) {
    rooms.delete(room);
    roomPlayerStates.delete(room);
    roomWorldDiffs.delete(room);
    roomSplats.delete(room);
    roomAnimals.delete(room);
  }
}

function releaseAnimalsForSender(room, sender) {
  const animalsMap = getRoomAnimals(room);
  for (const [idx, info] of animalsMap.entries()) {
    if (info && info.holder === sender) {
      animalsMap.set(idx, { state: 'free', holder: null });
    }
  }
}

function safeNumber(v, fallback = 0) {
  return typeof v === 'number' && Number.isFinite(v) ? v : fallback;
}

function safeString(v, maxLen = 24) {
  if (typeof v !== 'string') return '';
  return v.trim().slice(0, maxLen);
}

wss.on('connection', (ws) => {
  let currentRoom = null;
  let currentSender = null;

  ws.on('message', (raw) => {
    let data;
    try {
      const text = typeof raw === 'string' ? raw : raw.toString();
      if (text.length > 32768) return;
      data = JSON.parse(text);
    } catch (_) {
      return;
    }

    if (!data || typeof data !== 'object') return;
    const room = safeString(data.room, 24).toUpperCase();
    const sender = safeString(data.sender, 24);
    if (!room || !sender) return;

    if (currentRoom && (currentRoom !== room || (currentSender && currentSender !== sender))) {
      const oldPlayers = getRoomPlayers(currentRoom);
      if (currentSender) {
        oldPlayers.delete(currentSender);
        releaseAnimalsForSender(currentRoom, currentSender);
      }
      if (rooms.has(currentRoom)) {
        rooms.get(currentRoom).delete(ws);
        if (currentSender) {
          const byePayload = JSON.stringify({ type: 'bye', room: currentRoom, sender: currentSender });
          for (const client of rooms.get(currentRoom)) {
            if (client !== ws && client.readyState === WebSocket.OPEN) {
              client.send(byePayload);
            }
          }
        }
        cleanupRoomIfEmpty(currentRoom);
      }
    }

    currentRoom = room;
    currentSender = sender;
    if (!rooms.has(room)) rooms.set(room, new Set());
    rooms.get(room).add(ws);

    let forwardData = null;

    if (data.type === 'state') {
      const cleanState = {
        type: 'state',
        room,
        sender,
        pseudo: safeString(data.pseudo, 16) || sender,
        x: Math.max(-200, Math.min(200, safeNumber(data.x, 0))),
        y: Math.max(-50, Math.min(120, safeNumber(data.y, 0))),
        z: Math.max(-200, Math.min(200, safeNumber(data.z, 0))),
        yaw: safeNumber(data.yaw, 0),
        pitch: Math.max(-1.5, Math.min(1.5, safeNumber(data.pitch, 0))),
        timeOfDay: Math.max(0, Math.min(1, safeNumber(data.timeOfDay, 0.35))),
        moving: Boolean(data.moving),
        isPetting: Boolean(data.isPetting),
        isCaca: Boolean(data.isCaca),
        isCleaning: Boolean(data.isCleaning),
        isCum: Boolean(data.isCum),
        isUltimateCum: Boolean(data.isUltimateCum),
        isFlying: Boolean(data.isFlying)
      };
      getRoomPlayers(room).set(sender, cleanState);
      forwardData = cleanState;
    } else if (data.type === 'block_set') {
      const x = Math.round(safeNumber(data.x, NaN));
      const y = Math.round(safeNumber(data.y, NaN));
      const z = Math.round(safeNumber(data.z, NaN));
      const blockType = safeString(data.blockType, 16);
      if (!Number.isFinite(x) || !Number.isFinite(y) || !Number.isFinite(z) || !blockType) return;
      getRoomDiffs(room).set(`${x},${y},${z}`, { action: 'set', x, y, z, blockType });
      forwardData = { type: 'block_set', room, sender, x, y, z, blockType };
    } else if (data.type === 'block_remove') {
      const x = Math.round(safeNumber(data.x, NaN));
      const y = Math.round(safeNumber(data.y, NaN));
      const z = Math.round(safeNumber(data.z, NaN));
      if (!Number.isFinite(x) || !Number.isFinite(y) || !Number.isFinite(z)) return;
      getRoomDiffs(room).set(`${x},${y},${z}`, { action: 'remove', x, y, z });
      forwardData = { type: 'block_remove', room, sender, x, y, z };
    } else if (data.type === 'block_stain_white') {
      const x = Math.round(safeNumber(data.x, NaN));
      const y = Math.round(safeNumber(data.y, NaN));
      const z = Math.round(safeNumber(data.z, NaN));
      if (!Number.isFinite(x) || !Number.isFinite(y) || !Number.isFinite(z)) return;
      getRoomDiffs(room).set(`${x},${y},${z}`, { action: 'stain_white', x, y, z });
      forwardData = { type: 'block_stain_white', room, sender, x, y, z };
    } else if (data.type === 'block_break_progress') {
      const x = Math.round(safeNumber(data.x, NaN));
      const y = Math.round(safeNumber(data.y, NaN));
      const z = Math.round(safeNumber(data.z, NaN));
      const progress = Math.max(0, Math.min(1, safeNumber(data.progress, 0)));
      if (!Number.isFinite(x) || !Number.isFinite(y) || !Number.isFinite(z)) return;
      forwardData = { type: 'block_break_progress', room, sender, x, y, z, progress };
    } else if (data.type === 'paint_splat') {
      const kind = data.kind === 'brown' ? 'brown' : data.kind === 'clean' ? 'clean' : 'white';
      const x = Math.max(-60, Math.min(60, safeNumber(data.x, 0)));
      const y = Math.max(-20, Math.min(40, safeNumber(data.y, 0.5)));
      const z = Math.max(-60, Math.min(60, safeNumber(data.z, 0)));
      const splats = getRoomSplats(room);
      if (kind === 'clean') {
        for (let i = splats.length - 1; i >= 0; i--) {
          const sp = splats[i];
          if (Math.hypot(sp.x - x, sp.z - z) <= 2.4) splats.splice(i, 1);
        }
      } else {
        splats.push({ kind, x, y, z });
        if (splats.length > 90) splats.shift();
      }
      forwardData = { type: 'paint_splat', room, sender, kind, x, y, z };
    } else if (data.type === 'ultimate_cum') {
      const x = Math.max(-60, Math.min(60, safeNumber(data.x, 0)));
      const y = Math.max(-20, Math.min(40, safeNumber(data.y, 1.5)));
      const z = Math.max(-60, Math.min(60, safeNumber(data.z, 0)));
      forwardData = { type: 'ultimate_cum', room, sender, x, y, z };
    } else if (data.type === 'animal_grab') {
      const animalIndex = Math.round(safeNumber(data.animalIndex, -1));
      const action = safeString(data.action, 16);
      if (animalIndex < 0 || !action) return;
      const animalsMap = getRoomAnimals(room);
      const prev = animalsMap.get(animalIndex) || { state: 'free', holder: null, pregnant: false };
      if (action === 'grab') animalsMap.set(animalIndex, { ...prev, state: 'held', holder: sender });
      else if (action === 'release') animalsMap.set(animalIndex, { ...prev, state: 'free', holder: null });
      else if (action === 'explode') animalsMap.set(animalIndex, { state: 'dead', holder: null, pregnant: false });
      forwardData = { type: 'animal_grab', room, sender, animalIndex, action };
    } else if (data.type === 'animal_pregnant') {
      const animalIndex = Math.round(safeNumber(data.animalIndex, -1));
      const duration = Math.max(1, Math.min(30, safeNumber(data.duration, 10)));
      if (animalIndex < 0) return;
      const animalsMap = getRoomAnimals(room);
      const prev = animalsMap.get(animalIndex) || { state: 'free', holder: null };
      animalsMap.set(animalIndex, { ...prev, pregnant: true });
      forwardData = { type: 'animal_pregnant', room, sender, animalIndex, duration };
    } else if (data.type === 'animals_tick' && Array.isArray(data.items)) {
      const animalsMap = getRoomAnimals(room);
      const items = data.items.slice(0, 12).map((it) => {
        const idx = Math.round(safeNumber(it && it.i, -1));
        const p = Boolean(it && it.p);
        if (idx >= 0 && p) {
          const prev = animalsMap.get(idx) || { state: 'free', holder: null };
          animalsMap.set(idx, { ...prev, pregnant: true });
        }
        return {
          i: idx,
          x: Math.max(-60, Math.min(60, safeNumber(it && it.x, 0))),
          y: Math.max(-20, Math.min(40, safeNumber(it && it.y, 1))),
          z: Math.max(-60, Math.min(60, safeNumber(it && it.z, 0))),
          a: safeNumber(it && it.a, 0),
          m: Boolean(it && it.m),
          v: it && it.v === false ? false : true,
          p
        };
      }).filter((it) => it.i >= 0);
      forwardData = { type: 'animals_tick', room, sender, items };
    } else if (data.type === 'microwave_cook') {
      const animalIndex = Math.round(safeNumber(data.animalIndex, -1));
      const itemType = data.itemType === 'caca' ? 'caca' : 'animal';
      const animalName = safeString(data.animalName, 16) || 'Animal';
      const count = Math.max(1, Math.min(4, Math.round(safeNumber(data.count, 1))));
      const duration = Math.max(0.5, Math.min(15, safeNumber(data.duration, 4)));
      if (animalIndex >= 0) {
        getRoomAnimals(room).set(animalIndex, { state: 'cooking', holder: null });
      }
      forwardData = { type: 'microwave_cook', room, sender, animalIndex, itemType, animalName, count, duration };
    } else if (data.type === 'hello') {
      const pseudo = safeString(data.pseudo, 16) || sender;
      const diffs = Array.from(getRoomDiffs(room).values());
      if (diffs.length > 0 && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ type: 'world_sync', room, sender: 'server', diffs }));
      }
      const splats = getRoomSplats(room);
      if (splats.length > 0 && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ type: 'splats_sync', room, sender: 'server', splats }));
      }
      const animalsMap = getRoomAnimals(room);
      if (animalsMap.size > 0 && ws.readyState === WebSocket.OPEN) {
        const entries = Array.from(animalsMap.entries()).map(([animalIndex, info]) => ({ animalIndex, ...info }));
        ws.send(JSON.stringify({ type: 'animals_sync', room, sender: 'server', animals: entries }));
      }
      const playersMap = getRoomPlayers(room);
      for (const [peerId, st] of playersMap.entries()) {
        if (peerId !== sender && ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify(st));
        }
      }
      forwardData = { type: 'hello', room, sender, pseudo };
    } else if (data.type === 'bye') {
      getRoomPlayers(room).delete(sender);
      releaseAnimalsForSender(room, sender);
      forwardData = { type: 'bye', room, sender };
    } else {
      return;
    }

    const payload = JSON.stringify(forwardData);
    for (const client of rooms.get(room)) {
      if (client !== ws && client.readyState === WebSocket.OPEN) {
        client.send(payload);
      }
    }
  });

  ws.on('close', () => {
    if (!currentRoom) return;
    const room = currentRoom;
    const sender = currentSender;
    if (rooms.has(room)) {
      rooms.get(room).delete(ws);
      if (sender) {
        getRoomPlayers(room).delete(sender);
        releaseAnimalsForSender(room, sender);
        const byePayload = JSON.stringify({ type: 'bye', room, sender });
        for (const client of rooms.get(room)) {
          if (client.readyState === WebSocket.OPEN) {
            client.send(byePayload);
          }
        }
      }
      cleanupRoomIfEmpty(room);
    }
  });
});

server.listen(PORT, () => {
  console.log(`Serveur WebSocket en écoute sur le port ${PORT}`);
});
