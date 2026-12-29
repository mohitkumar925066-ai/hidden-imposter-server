const WebSocket = require("ws");
const crypto = require("crypto");

const PORT = process.env.PORT || 3000;
const wss = new WebSocket.Server({ port: PORT });

const rooms = new Map();

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function broadcast(room, data) {
  room.players.forEach(p => send(p.ws, data));
}

function publicPlayers(room) {
  return room.players.map(p => ({
    id: p.id,
    name: p.name
  }));
}

wss.on("connection", ws => {
  ws.on("message", raw => {
    let msg;

    try {
      msg = JSON.parse(raw);
    } catch {
      return send(ws, { type: "error", message: "Invalid message" });
    }

    if (msg.type === "create") {
      let code;

      do {
        code = crypto.randomBytes(3).toString("hex").toUpperCase();
      } while (rooms.has(code));

      const player = {
        id: crypto.randomUUID(),
        name: String(msg.name || "Player").slice(0, 16),
        ws
      };

      const room = {
        players: [player],
        host: player.id,
        phase: "lobby",
        imposter: null,
        votes: {}
      };

      rooms.set(code, room);
      ws.roomCode = code;
      ws.playerId = player.id;

      send(ws, {
        type: "created",
        code,
        playerId: player.id
      });

      return;
    }

    if (msg.type === "join") {
      const code = String(msg.code || "").toUpperCase();
      const room = rooms.get(code);

      if (!room) return send(ws, { type: "error", message: "Room not found" });
      if (room.phase !== "lobby") return send(ws, { type: "error", message: "Game already started" });
      if (room.players.length >= 10) return send(ws, { type: "error", message: "Room full" });

      const player = {
        id: crypto.randomUUID(),
        name: String(msg.name || "Player").slice(0, 16),
        ws
      };

      room.players.push(player);
      ws.roomCode = code;
      ws.playerId = player.id;

      broadcast(room, {
        type: "players",
        players: publicPlayers(room)
      });

      return send(ws, {
        type: "joined",
        code,
        playerId: player.id
      });
    }

    const room = rooms.get(ws.roomCode);
    if (!room) return;

    const player = room.players.find(p => p.id === ws.playerId);
    if (!player) return;

    if (msg.type === "start") {
      if (room.host !== player.id) return;
      if (room.phase !== "lobby") return;
      if (room.players.length < 2) {
        return send(ws, { type: "error", message: "At least 2 players required" });
      }

      room.imposter = room.players[
        Math.floor(Math.random() * room.players.length)
      ].id;

      room.phase = "playing";
      room.startedAt = Date.now();

      room.players.forEach(p => {
        send(p.ws, {
          type: "game_started",
          role: p.id === room.imposter ? "imposter" : "investigator",
          players: publicPlayers(room),
          duration: 600
        });
      });

      return;
    }

    if (msg.type === "vote") {
      if (room.phase !== "playing") return;
      if (room.votes[player.id]) return;

      const target = room.players.find(p => p.id === msg.targetId);
      if (!target) return;

      room.votes[player.id] = target.id;

      if (Object.keys(room.votes).length === room.players.length) {
        const counts = {};

        Object.values(room.votes).forEach(id => {
          counts[id] = (counts[id] || 0) + 1;
        });

        const max = Math.max(...Object.values(counts));
        const winners = Object.keys(counts).filter(id => counts[id] === max);

        const caught = winners.length === 1 && winners[0] === room.imposter;

        room.phase = "ended";

        broadcast(room, {
          type: "result",
          caught,
          winners,
          imposter: room.imposter
        });
      } else {
        broadcast(room, {
          type: "vote_update",
          count: Object.keys(room.votes).length
        });
      }
    }
  });

  ws.on("close", () => {
    const room = rooms.get(ws.roomCode);
    if (!room) return;

    room.players = room.players.filter(p => p.ws !== ws);

    if (room.players.length === 0) {
      rooms.delete(ws.roomCode);
    } else {
      broadcast(room, {
        type: "players",
        players: publicPlayers(room)
      });
    }
  });
});

console.log("Hidden Imposter server running on port", PORT);
