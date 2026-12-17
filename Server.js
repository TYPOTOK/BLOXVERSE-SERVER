// BLOXVERSE WebSocket Multiplayer Relay Server (Node.js + ws)
// Install: npm install ws
// Run:     PORT=8080 node server.js

const http = require("http");
const { URL } = require("url");
const { WebSocketServer } = require("ws");

const PORT = Number(process.env.PORT || 8080);
const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
  res.end(JSON.stringify({ ok: true, service: "bloxverse-ws-relay" }));
});

const wss = new WebSocketServer({ server });
const rooms = new Map(); // roomId -> Map(clientId -> { ws, id, presence })

function getRoom(roomId) {
  const key = String(roomId || "bloxverse-main").slice(0, 64);
  if (!rooms.has(key)) rooms.set(key, new Map());
  return rooms.get(key);
}

function broadcastSnapshot(roomMap) {
  const peers = [];
  for (const [id, entry] of roomMap.entries()) {
    if (entry.presence) {
      peers.push({ id, presence: entry.presence });
    }
  }
  const msg = JSON.stringify({ type: "snapshot", peers });
  for (const [, entry] of roomMap.entries()) {
    if (entry.ws.readyState === 1) {
      try { entry.ws.send(msg); } catch (e) {}
    }
  }
}

wss.on("connection", (ws, req) => {
  let parsedUrl;
  try {
    parsedUrl = new URL(req.url || "/", "http://localhost");
  } catch (e) {
    ws.close();
    return;
  }

  const roomId = String(parsedUrl.searchParams.get("room") || "bloxverse-main").slice(0, 64);
  const clientId = String(parsedUrl.searchParams.get("id") || ("c_" + Math.random().toString(36).slice(2, 10))).slice(0, 48);
  const roomMap = getRoom(roomId);

  const entry = { ws, id: clientId, presence: null };
  roomMap.set(clientId, entry);

  ws.on("message", (raw) => {
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch (e) {
      return;
    }
    if (!data || typeof data !== "object") return;
    const targetRoomId = String(data.roomId || roomId).slice(0, 64);
    const activeRoom = getRoom(targetRoomId);
    if (activeRoom !== roomMap) {
      roomMap.delete(clientId);
      activeRoom.set(clientId, entry);
    }

    if (data.type === "presence" && data.presence && typeof data.presence === "object") {
      entry.presence = data.presence;
      const forward = JSON.stringify({
        type: "presence",
        roomId: targetRoomId,
        from: clientId,
        presence: data.presence
      });
      for (const [otherId, other] of activeRoom.entries()) {
        if (otherId !== clientId && other.ws.readyState === 1) {
          try { other.ws.send(forward); } catch (e) {}
        }
      }
    } else if (data.type === "bye") {
      activeRoom.delete(clientId);
      const byeMsg = JSON.stringify({ type: "bye", roomId: targetRoomId, from: clientId });
      for (const [otherId, other] of activeRoom.entries()) {
        if (otherId !== clientId && other.ws.readyState === 1) {
          try { other.ws.send(byeMsg); } catch (e) {}
        }
      }
    }
  });

  ws.on("close", () => {
    roomMap.delete(clientId);
    const byeMsg = JSON.stringify({ type: "bye", roomId, from: clientId });
    for (const [otherId, other] of roomMap.entries()) {
      if (otherId !== clientId && other.ws.readyState === 1) {
        try { other.ws.send(byeMsg); } catch (e) {}
      }
    }
  });
});

setInterval(() => {
  for (const [, roomMap] of rooms.entries()) {
    if (roomMap.size > 0) broadcastSnapshot(roomMap);
  }
}, 4000);

server.listen(PORT, () => {
  console.log("BLOXVERSE WebSocket relay listening on port", PORT);
});
