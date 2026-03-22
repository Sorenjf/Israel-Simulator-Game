const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;

// --- HTTP server: serves index.html ---
const server = http.createServer((req, res) => {
  // Serve index.html for any request
  const filePath = path.join(__dirname, 'index.html');
  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(500);
      res.end('Error loading game');
      return;
    }
    res.writeHead(200, { 'Content-Type': 'text/html' });
    res.end(data);
  });
});

// --- WebSocket relay server ---
const wss = new WebSocketServer({ server });

// Rooms: { roomCode: { host: ws, guests: Map<socketId, ws> } }
const rooms = {};
let nextSocketId = 1;

wss.on('connection', (ws) => {
  const socketId = String(nextSocketId++);
  ws._socketId = socketId;
  ws._roomCode = null;
  ws._isHost = false;

  ws.on('message', (raw) => {
    let data;
    try { data = JSON.parse(raw); } catch { return; }

    // --- HOST creates a room ---
    if (data.type === 'createRoom') {
      const code = data.roomCode;
      if (rooms[code]) {
        ws.send(JSON.stringify({ type: 'error', message: 'Room already exists' }));
        return;
      }
      rooms[code] = { host: ws, guests: new Map() };
      ws._roomCode = code;
      ws._isHost = true;
      ws.send(JSON.stringify({ type: 'roomCreated', roomCode: code }));
      console.log(`Room ${code} created`);
      return;
    }

    // --- GUEST joins a room ---
    if (data.type === 'joinRoom') {
      const code = data.roomCode;
      const room = rooms[code];
      if (!room || !room.host) {
        ws.send(JSON.stringify({ type: 'error', message: 'Room not found' }));
        return;
      }
      room.guests.set(socketId, ws);
      ws._roomCode = code;
      ws._isHost = false;
      ws.send(JSON.stringify({ type: 'joined' }));
      // Tell the host a new player joined
      room.host.send(JSON.stringify({
        type: 'join',
        socketId,
        name: data.name,
        emoji: data.emoji,
      }));
      console.log(`Player "${data.name}" joined room ${code}`);
      return;
    }

    // --- All other messages: relay between host <-> guests ---
    const room = rooms[ws._roomCode];
    if (!room) return;

    if (ws._isHost) {
      // Host is sending — route to guests
      if (data._targetSocketId) {
        // Send to one specific guest
        const target = room.guests.get(data._targetSocketId);
        if (target && target.readyState === 1) {
          target.send(JSON.stringify(data));
        }
      } else if (data._excludeSocketId) {
        // Send to all guests except one
        room.guests.forEach((guestWs, gId) => {
          if (gId !== data._excludeSocketId && guestWs.readyState === 1) {
            guestWs.send(JSON.stringify(data));
          }
        });
      } else {
        // Broadcast to ALL guests
        room.guests.forEach((guestWs) => {
          if (guestWs.readyState === 1) {
            guestWs.send(JSON.stringify(data));
          }
        });
      }
    } else {
      // Guest is sending — forward to host with sender info
      if (room.host && room.host.readyState === 1) {
        data._senderSocketId = socketId;
        room.host.send(JSON.stringify(data));
      }
    }
  });

  ws.on('close', () => {
    const room = rooms[ws._roomCode];
    if (!room) return;

    if (ws._isHost) {
      // Host disconnected — notify all guests, destroy room
      room.guests.forEach((guestWs) => {
        if (guestWs.readyState === 1) {
          guestWs.send(JSON.stringify({ type: 'hostDisconnected' }));
        }
      });
      delete rooms[ws._roomCode];
      console.log(`Room ${ws._roomCode} closed (host left)`);
    } else {
      // Guest disconnected — notify host
      room.guests.delete(socketId);
      if (room.host && room.host.readyState === 1) {
        room.host.send(JSON.stringify({ type: 'guestDisconnected', socketId }));
      }
      console.log(`Guest ${socketId} left room ${ws._roomCode}`);
    }
  });
});

server.listen(PORT, () => {
  console.log(`\n  Israel Simulator is running!`);
  console.log(`  Local:   http://localhost:${PORT}`);
  console.log(`\n  Share your public URL for friends to join.\n`);
});
