// Relay: Roblox script -> POST /sync ; browsers/VR <- SSE /events ; chat both ways.
// Run:  node server.js   (no npm install needed, Node 16+)
const http = require("http");
const fs = require("fs");
const path = require("path");
const PORT = process.env.PORT || 3000;

const state = new Map();      // partId -> array
let host = { head: [0, 10, 0], name: "Host", last: 0 };
const chats = [];             // {n,t,src}
let total = 0;                // chats ever received (cursor for Roblox)
const clients = new Set();
const poses = new Map();

const send = (res, ev, data) => res.write(`event: ${ev}\ndata: ${JSON.stringify(data)}\n\n`);
const bc = (ev, data) => { for (const c of clients) send(c, ev, data); };

function body(req) {
  return new Promise((ok) => {
    let b = "";
    req.on("data", (d) => { b += d; if (b.length > 8e6) req.destroy(); });
    req.on("end", () => { try { ok(JSON.parse(b || "{}")); } catch { ok({}); } });
  });
}

function addChat(n, t, src) {
  n = String(n).slice(0, 24); t = String(t).slice(0, 200);
  if (!t.trim()) return;
  const m = { n, t, src };
  chats.push(m); total++;
  if (chats.length > 500) chats.shift();
  bc("chat", m);
}

http.createServer(async (req, res) => {
  if (req.method === "GET" && (req.url === "/" || req.url.startsWith("/?"))) {
    res.writeHead(200, { "Content-Type": "text/html" });
    return res.end(fs.readFileSync(path.join(__dirname, "index.html")));
  }

  if (req.url === "/events") {
    res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache", Connection: "keep-alive" });
    send(res, "full", [...state.values()]);
    send(res, "host", host);
    send(res, "history", chats.slice(-30));
    clients.add(res);
    req.on("close", () => clients.delete(res));
    return;
  }

  if (req.method === "POST" && req.url === "/sync") {
    const d = await body(req);
    (d.u || []).forEach((e) => state.set(e[0], e));
    (d.d || []).forEach((id) => state.delete(id));
    host = { head: d.head || host.head, name: d.name || host.name, last: Date.now() };
    (d.chat || []).forEach((t) => addChat(host.name, t, "roblox"));
    bc("delta", { u: d.u || [], d: d.d || [] });
    bc("host", host);
    const missed = Math.min(chats.length, total - (Number(d.cur) || 0));
    res.writeHead(200, { "Content-Type": "application/json" });
    return res.end(JSON.stringify({ chat: missed > 0 ? chats.slice(-missed) : [], cur: total }));
  }

  if (req.method === "POST" && req.url === "/chat") {
    const d = await body(req);
    addChat(d.name || "Player", d.text || "", "web");
    res.writeHead(204); return res.end();
  }

  if (req.method === "POST" && req.url === "/pose") {
    const d = await body(req);
    if (d.id) { poses.set(d.id, Date.now()); bc("pose", d); }
    res.writeHead(204); return res.end();
  }

  res.writeHead(404); res.end();
}).listen(PORT, () => console.log("WebXR relay on :" + PORT));

setInterval(() => {
  for (const c of clients) c.write(": ping\n\n");
  for (const [id, t] of poses) if (Date.now() - t > 5000) { poses.delete(id); bc("leave", id); }
}, 15000);
