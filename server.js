const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server);
app.use(express.static("public"));

// ---- সেটিংস ----
const BAD_WORDS = ["badword1", "badword2"]; // এখানে নিষিদ্ধ শব্দ যোগ করো
const MAX_LEN = 500;
const REPORTS_TO_BAN = 3;
const BAN_MS = 10 * 60 * 1000;

let waiting = null;
const partners = new Map(); // socket.id -> partner socket
const reportCount = new Map(); // ip -> count
const bans = new Map(); // ip -> until (ms)

const getIp = (s) =>
  (s.handshake.headers["x-forwarded-for"] || s.handshake.address || "").split(",")[0].trim();

const clean = (t) => {
  let out = String(t).slice(0, MAX_LEN);
  for (const w of BAD_WORDS) out = out.replace(new RegExp(w, "gi"), "***");
  return out;
};

const broadcastOnline = () => io.emit("online", io.engine.clientsCount);

function leave(s, notify = true) {
  if (waiting && waiting.id === s.id) waiting = null;
  const p = partners.get(s.id);
  if (p) {
    partners.delete(s.id);
    partners.delete(p.id);
    if (notify) p.emit("partner_left");
  }
}

function pair(a) {
  leave(a);
  if (waiting && waiting.id !== a.id && waiting.connected) {
    const b = waiting;
    waiting = null;
    partners.set(a.id, b);
    partners.set(b.id, a);
    a.emit("matched");
    b.emit("matched");
  } else {
    waiting = a;
    a.emit("waiting");
  }
}

io.on("connection", (socket) => {
  const ip = getIp(socket);
  let times = [];
  broadcastOnline();

  socket.on("start", () => {
    if ((bans.get(ip) || 0) > Date.now()) return socket.emit("banned");
    pair(socket);
  });

  socket.on("message", (text) => {
    const p = partners.get(socket.id);
    if (!p || typeof text !== "string" || !text.trim()) return;
    const now = Date.now();
    times = times.filter((t) => now - t < 5000);
    if (times.length >= 5) return socket.emit("slow_down");
    times.push(now);
    p.emit("message", clean(text));
  });

  socket.on("typing", () => partners.get(socket.id)?.emit("typing"));

  socket.on("report", () => {
    const p = partners.get(socket.id);
    if (!p) return;
    const pip = getIp(p);
    const n = (reportCount.get(pip) || 0) + 1;
    reportCount.set(pip, n);
    if (n >= REPORTS_TO_BAN) {
      bans.set(pip, Date.now() + BAN_MS);
      reportCount.set(pip, 0);
      p.emit("banned");
    }
    socket.emit("reported");
  });

  socket.on("leave", () => leave(socket));

  socket.on("disconnect", () => {
    leave(socket);
    broadcastOnline();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log("Running on port " + PORT));
