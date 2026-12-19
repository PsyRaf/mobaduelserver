const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;

// HTTP health check endpoint (required by Render.com)
const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("Iron Lane 1v1 Relay Server OK\n");
});

const wss = new WebSocketServer({ server });

// Active rooms: code -> { host: ws, client: ws | null }
const rooms = new Map();
let quickQueue = null; // waiting ws for 1-click Quick Match

function genCode() {
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let code = "";
  for (let i = 0; i < 4; i++) {
    code += chars[Math.floor(Math.random() * chars.length)];
  }
  return rooms.has(code) ? genCode() : code;
}

function sendJson(ws, obj) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(obj));
  }
}

function cleanupSocket(ws) {
  if (quickQueue === ws) {
    quickQueue = null;
  }
  const code = ws._roomCode;
  if (!code) return;
  const room = rooms.get(code);
  ws._roomCode = null;
  if (!room) return;

  const other = room.host === ws ? room.client : room.host;
  rooms.delete(code);
  if (other) {
    other._roomCode = null;
    sendJson(other, { type: "peer_left" });
  }
}

wss.on("connection", (ws) => {
  ws._roomCode = null;
  ws._isAlive = true;

  ws.on("pong", () => {
    ws._isAlive = true;
  });

  ws.on("message", (data, isBinary) => {
    // Binary frames are raw Godot game packets -> relay directly to the matched peer!
    if (isBinary) {
      const code = ws._roomCode;
      if (!code) return;
      const room = rooms.get(code);
      if (!room) return;
      const target = room.host === ws ? room.client : room.host;
      if (target && target.readyState === 1) {
        target.send(data, { binary: true });
      }
      return;
    }

    // Text frames are JSON matchmaking / room control commands
    let msg;
    try {
      msg = JSON.parse(data.toString());
    } catch {
      return;
    }

    if (msg.type === "create") {
      cleanupSocket(ws);
      const code = genCode();
      rooms.set(code, { host: ws, client: null });
      ws._roomCode = code;
      sendJson(ws, { type: "created", code });
    } else if (msg.type === "join") {
      cleanupSocket(ws);
      const code = String(msg.code || "").trim().toUpperCase();
      const room = rooms.get(code);
      if (!room) {
        sendJson(ws, { type: "error", reason: `Room '${code}' not found.` });
        return;
      }
      if (room.client) {
        sendJson(ws, { type: "error", reason: `Room '${code}' is already full.` });
        return;
      }
      room.client = ws;
      ws._roomCode = code;
      sendJson(room.host, { type: "matched", role: "host", code });
      sendJson(room.client, { type: "matched", role: "client", code });
    } else if (msg.type === "quick") {
      cleanupSocket(ws);
      if (quickQueue && quickQueue.readyState === 1 && quickQueue !== ws) {
        const host = quickQueue;
        quickQueue = null;
        const code = genCode();
        rooms.set(code, { host, client: ws });
        host._roomCode = code;
        ws._roomCode = code;
        sendJson(host, { type: "matched", role: "host", code });
        sendJson(ws, { type: "matched", role: "client", code });
      } else {
        quickQueue = ws;
        sendJson(ws, { type: "queued" });
      }
    }
  });

  ws.on("close", () => cleanupSocket(ws));
  ws.on("error", () => cleanupSocket(ws));
});

// Keep Render WebSocket connections alive every 25s
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws._isAlive) return ws.terminate();
    ws._isAlive = false;
    ws.ping();
  });
}, 25000);

server.listen(PORT, () => {
  console.log(`Iron Lane 1v1 Relay listening on port ${PORT}`);
});
