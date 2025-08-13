// server.js
const http = require("http");
const crypto = require("crypto");
const WebSocket = require("ws");

// Endpoint HTTP mínimo para health/port-scan de Render
const server = http.createServer((req, res) => {
  if (req.method === "GET" || req.method === "HEAD") {
    res.writeHead(200, { "Content-Type": "text/plain" });
    return res.end("Servidor WebSocket activo");
  }
  res.writeHead(405);
  res.end();
});

const wss = new WebSocket.Server({ server });

const clients = new Map(); // ws -> { id, room }
const rooms = new Map();   // roomId -> Set(ws)

function joinRoom(ws, roomId) {
  if (!rooms.has(roomId)) rooms.set(roomId, new Set());
  rooms.get(roomId).add(ws);
  clients.get(ws).room = roomId;
}

function leaveRoom(ws) {
  const meta = clients.get(ws);
  if (meta?.room) rooms.get(meta.room)?.delete(ws);
  if (meta) meta.room = null;
}

function broadcast(roomId, payload, exclude) {
  const str = JSON.stringify(payload);
  for (const ws of rooms.get(roomId) || []) {
    if (ws !== exclude && ws.readyState === WebSocket.OPEN) ws.send(str);
  }
}

wss.on("connection", (ws, req) => {
  // Opcional: valida origen (permite Godot nativo sin origin)
  const origin = req.headers.origin;
  if (origin && !origin.includes("itch.io") && !origin.includes("itch.zone")) {
    ws.close(1008, "Origen no permitido");
    return;
  }

  const id = crypto.randomUUID();
  clients.set(ws, { id, room: null });

  // Heartbeat (ping/pong) para cerrar zombies
  ws.isAlive = true;
  ws.on("pong", () => (ws.isAlive = true));

  ws.on("message", (data) => {
    let msg;
    try { msg = JSON.parse(data); } catch { return; }

    const meta = clients.get(ws);
    switch (msg.type) {
      case "join": {
        leaveRoom(ws);
        const room = String(msg.room || "lobby");
        joinRoom(ws, room);
        console.log("un usuario ha entrado");
        ws.send(JSON.stringify({ type: "welcome", id, room }));
        break;
      }
      case "input": {
        if (!meta?.room) return;
        // TODO: validar input/estado en servidor (autoridad)
        broadcast(meta.room, { type: "state", id, pos: msg.pos, t: msg.t }, ws);
        break;
      }
      case "ping": {
        ws.send(JSON.stringify({ type: "pong", t: msg.t }));
        break;
      }
    }
  });

  ws.on("close", () => {
    leaveRoom(ws);
    clients.delete(ws);
  });
});

// Intervalo ping para detectar desconexiones silenciosas
const interval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

wss.on("close", () => clearInterval(interval));

const PORT = process.env.PORT || 8080;
server.listen(PORT, "0.0.0.0", () => console.log("HTTP/WS escuchando en", PORT));
