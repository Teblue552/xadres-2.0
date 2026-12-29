// Servidor do Xadrez do meu jeito: serve o jogo (pasta public) e faz a ponte entre os dois jogadores (WebSocket em /ws).
const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const PUB = path.join(__dirname, "public");
const MIME = {
  ".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".json": "application/json",
  ".webmanifest": "application/manifest+json", ".png": "image/png", ".ico": "image/x-icon", ".svg": "image/svg+xml", ".txt": "text/plain; charset=utf-8"
};

const server = http.createServer((req, res) => {
  let u = "/";
  try { u = decodeURIComponent((req.url || "/").split("?")[0]); } catch (e) {}
  if (u === "/health") { res.writeHead(200); res.end("ok"); return; }
  if (u === "/") u = "/index.html";
  const f = path.normalize(path.join(PUB, u));
  if (!f.startsWith(PUB)) { res.writeHead(403); res.end(); return; }
  fs.readFile(f, (e, d) => {
    if (e) { res.writeHead(404); res.end("404"); return; }
    res.writeHead(200, { "Content-Type": MIME[path.extname(f)] || "application/octet-stream", "Cache-Control": "no-cache" });
    res.end(d);
  });
});

const wss = new WebSocketServer({ server, path: "/ws", maxPayload: 512 * 1024 });
const rooms = new Map(); // código -> sala
const CH = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const MAX_ROOMS = 1000;
const send = (ws, o) => { if (ws && ws.readyState === 1) ws.send(typeof o === "string" ? o : JSON.stringify(o)); };
const other = c => (c === "w" ? "b" : "w");

function newCode() {
  for (let i = 0; i < 100; i++) {
    let c = "";
    for (let k = 0; k < 4; k++) c += CH[(Math.random() * CH.length) | 0];
    if (!rooms.has(c)) return c;
  }
  return null;
}

wss.on("connection", ws => {
  ws.alive = true;
  ws.room = null;
  ws.color = null;
  ws.on("pong", () => { ws.alive = true; });

  ws.on("message", raw => {
    let m;
    try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m.t !== "string") return;
    ws.alive = true;

    if (m.t === "ping") { send(ws, { t: "pong" }); return; }

    if (m.t === "create") {
      if (rooms.size >= MAX_ROOMS) { send(ws, { t: "err", msg: "Servidor cheio, tente de novo em instantes.", fatal: true }); return; }
      const code = newCode();
      if (!code) { send(ws, { t: "err", msg: "Não consegui criar a sala.", fatal: true }); return; }
      const world = [1, 2, 4].includes(m.world) ? m.world : 1;
      const room = { code, world, p: { w: { ws, pid: String(m.pid || ""), on: true }, b: null }, last: null, rem: { w: false, b: false }, t: Date.now() };
      rooms.set(code, room);
      ws.room = room; ws.color = "w";
      send(ws, { t: "created", code, color: "w", world });
      return;
    }

    if (m.t === "join") {
      const code = String(m.code || "").toUpperCase();
      const room = rooms.get(code);
      if (!room) { send(ws, { t: "err", msg: "Sala não encontrada. Confira o código.", fatal: true }); return; }
      const pid = String(m.pid || "");
      // reconexão de quem já estava na sala
      for (const c of ["w", "b"]) {
        const pl = room.p[c];
        if (pl && pl.pid && pl.pid === pid) {
          if (pl.ws && pl.ws !== ws) { try { pl.ws.room = null; pl.ws.close(); } catch (e) {} }
          pl.ws = ws; pl.on = true; ws.room = room; ws.color = c; room.t = Date.now();
          send(ws, { t: "rejoined", color: c, world: room.world, code });
          // só reenvia o tabuleiro se o jogador estiver atrasado (quem voltou com mais lances que o servidor não é sobrescrito)
          const upToDate = typeof m.hn === "number" && m.hn >= 0 && m.hn >= (room.hn || 0);
          if (room.last && !upToDate) send(ws, room.last);
          else if (!room.last && c === "w" && room.p.b) send(ws, { t: "ready", color: "w", world: room.world, code });
          const o = room.p[other(c)];
          if (o && o.on) send(o.ws, { t: "peer", s: "back" });
          return;
        }
      }
      if (room.p.b) { send(ws, { t: "err", msg: "Essa sala já está cheia.", fatal: true }); return; }
      room.p.b = { ws, pid, on: true };
      ws.room = room; ws.color = "b"; room.t = Date.now();
      send(ws, { t: "ready", color: "b", world: room.world, code });
      send(room.p.w.ws, { t: "ready", color: "w", world: room.world, code });
      return;
    }

    const room = ws.room;
    if (!room || !ws.color) return;
    const peer = room.p[other(ws.color)];
    room.t = Date.now();

    if (m.t === "state") {
      room.last = typeof raw === "string" ? raw : raw.toString();
      room.hn = Number.isInteger(m.hn) ? m.hn : 0;
      if (peer && peer.on) send(peer.ws, room.last);
      return;
    }
    if (m.t === "sync") { if (peer && peer.on) send(peer.ws, { t: "sync" }); return; }
    if (m.t === "resign") { if (peer && peer.on) send(peer.ws, { t: "resign", from: ws.color }); return; }
    if (m.t === "rematch") {
      room.rem[ws.color] = true;
      if (room.rem.w && room.rem.b) {
        room.rem = { w: false, b: false };
        const a = room.p.w, b = room.p.b;
        room.p.w = b; room.p.b = a; room.last = null; room.hn = 0;
        if (a && a.ws) a.ws.color = "b";
        if (b && b.ws) b.ws.color = "w";
        send(room.p.w.ws, { t: "rematch-go", color: "w" });
        send(room.p.b.ws, { t: "rematch-go", color: "b" });
      } else if (peer && peer.on) send(peer.ws, { t: "rematch" });
      return;
    }
  });

  ws.on("close", () => {
    const room = ws.room;
    if (!room || !ws.color) return;
    const pl = room.p[ws.color];
    if (pl && pl.ws === ws) {
      pl.on = false;
      const o = room.p[other(ws.color)];
      if (o && o.on) send(o.ws, { t: "peer", s: "left" });
    }
  });
});

// mantém as conexões vivas e limpa salas abandonadas
setInterval(() => {
  wss.clients.forEach(ws => {
    if (!ws.alive) { try { ws.terminate(); } catch (e) {} return; }
    ws.alive = false;
    try { ws.ping(); } catch (e) {}
  });
  const now = Date.now();
  for (const [code, room] of rooms) {
    const anyOn = (room.p.w && room.p.w.on) || (room.p.b && room.p.b.on);
    if (!anyOn && now - room.t > 15 * 60 * 1000) rooms.delete(code);
    else if (!room.p.b && now - room.t > 30 * 60 * 1000) rooms.delete(code);
  }
}, 30000);

server.listen(PORT, () => console.log("Xadrez online rodando na porta " + PORT));
