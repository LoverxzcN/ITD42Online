const http = require("http");
const crypto = require("crypto");
const express = require("express");
const { WebSocketServer } = require("ws");

const app = express();

app.use(
  express.json({
    limit: "32mb"
  })
);

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");

  if (req.method === "OPTIONS") {
    res.status(204).end();
    return;
  }

  next();
});

app.get("/health", (_req, res) => {
  res.json({ ok: true });
});

const rooms = new Map();

function randomRoomId() {
  return crypto.randomBytes(6).toString("hex");
}

function randomLeaderSecret() {
  return crypto.randomBytes(18).toString("base64url");
}

app.post("/api/rooms", (_req, res) => {
  let roomId = randomRoomId();

  while (rooms.has(roomId)) {
    roomId = randomRoomId();
  }

  const leaderSecret = randomLeaderSecret();

  rooms.set(roomId, {
    leaderSecret,
    revision: 0,
    token: "",
    sync: {
      artSchemes: [],
      activeArtSchemeId: ""
    },
    clients: new Set(),
    emptySince: Date.now()
  });

  res.json({ roomId, leaderSecret });
});

const server = http.createServer(app);
const wss = new WebSocketServer({
  noServer: true
});

server.on("upgrade", (request, socket, head) => {
  const pathname = new URL(request.url || "/", "http://localhost").pathname;

  if (pathname !== "/ws" && pathname !== "/ws/") {
    socket.destroy();
    return;
  }

  wss.handleUpgrade(request, socket, head, (ws) => {
    wss.emit("connection", ws, request);
  });
});

wss.on("connection", (ws, req) => {
  const url = new URL(req.url || "/", "http://localhost");
  const roomId = (url.searchParams.get("room") || "").trim();
  const secret = url.searchParams.get("secret") || "";
  const room = rooms.get(roomId);

  if (!room) {
    ws.close(4404, "room not found");
    return;
  }

  const isLeader = Boolean(secret && secret === room.leaderSecret);

  ws.isLeader = isLeader;
  room.clients.add(ws);
  room.emptySince = null;

  ws.send(
    JSON.stringify({
      type: "hello",
      revision: room.revision,
      isLeader,
      roomId
    })
  );

  if (!isLeader) {
    ws.send(
      JSON.stringify({
        type: "state",
        revision: room.revision,
        token: room.token,
        sync: room.sync
      })
    );
  }

  ws.on("message", (raw) => {
    let msg;

    try {
      msg = JSON.parse(raw.toString());
    } catch (_error) {
      return;
    }

    if (msg.type === "ping") {
      ws.send(JSON.stringify({ type: "pong", t: msg.t }));
      return;
    }

    if (!ws.isLeader) {
      return;
    }

    if (msg.type === "push" && msg.sync && typeof msg.sync === "object") {
      room.revision += 1;
      room.token = typeof msg.token === "string" ? msg.token : "";
      room.sync = msg.sync;

      const payload = JSON.stringify({
        type: "state",
        revision: room.revision,
        token: room.token,
        sync: room.sync
      });

      for (const client of room.clients) {
        if (!client.isLeader) {
          client.send(payload);
        }
      }
    }
  });

  ws.on("close", () => {
    room.clients.delete(ws);

    if (room.clients.size === 0) {
      room.emptySince = Date.now();
    }
  });
});

setInterval(() => {
  const now = Date.now();
  const maxIdle = 6 * 60 * 60 * 1000;

  for (const [id, room] of rooms.entries()) {
    if (room.clients.size === 0 && room.emptySince && now - room.emptySince > maxIdle) {
      rooms.delete(id);
    }
  }
}, 60 * 1000);

const port = Number(process.env.PORT) || 3000;

server.listen(port, () => {
  console.log(`[itd42-sync] http+wss on :${port} (WS path /ws)`);
});
