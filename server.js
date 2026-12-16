const http = require("http");
const path = require("path");
const express = require("express");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const app = express();

app.use(express.static(path.join(__dirname, "public")));

app.get("/health", (_req, res) => {
  res.json({ ok: true, rooms: rooms.size });
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

// Map<roomCode, { sender: WebSocket | null, viewer: WebSocket | null }>
const rooms = new Map();

function getOrCreateRoom(code) {
  if (!rooms.has(code)) {
    rooms.set(code, { sender: null, viewer: null });
  }
  return rooms.get(code);
}

function safeSend(ws, payload) {
  if (ws && ws.readyState === ws.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.roomCode = null;
  ws.role = null;

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (msg.type === "join") {
      const code = String(msg.room || "").trim().toUpperCase();
      const role = msg.role === "sender" ? "sender" : "viewer";
      if (!code || code.length > 16) {
        safeSend(ws, { type: "error", message: "Invalid room code." });
        return;
      }

      ws.roomCode = code;
      ws.role = role;
      const room = getOrCreateRoom(code);

      if (room[role] && room[role] !== ws) {
        safeSend(room[role], { type: "error", message: "Replaced by a new connection." });
        room[role].close();
      }
      room[role] = ws;

      safeSend(ws, {
        type: "joined",
        room: code,
        role,
        peerConnected: Boolean(room[role === "sender" ? "viewer" : "sender"]),
      });

      const peer = room[role === "sender" ? "viewer" : "sender"];
      safeSend(peer, { type: "peer-joined", role });
      return;
    }

    if (!ws.roomCode || !ws.role) return;
    const room = rooms.get(ws.roomCode);
    if (!room) return;

    const peer = room[ws.role === "sender" ? "viewer" : "sender"];
    if (["offer", "answer", "ice-candidate", "stop"].includes(msg.type)) {
      safeSend(peer, msg);
    }
  });

  ws.on("close", () => {
    if (!ws.roomCode || !ws.role) return;
    const room = rooms.get(ws.roomCode);
    if (!room) return;

    if (room[ws.role] === ws) {
      room[ws.role] = null;
      const peer = room[ws.role === "sender" ? "viewer" : "sender"];
      safeSend(peer, { type: "peer-left", role: ws.role });
    }
    if (!room.sender && !room.viewer) {
      rooms.delete(ws.roomCode);
    }
  });
});

// Keep WebSocket connections alive on Render
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

wss.on("close", () => clearInterval(heartbeat));

server.listen(PORT, () => {
  console.log(`Chromebook Screen Relay listening on port ${PORT}`);
});
