import express from "express";
import http from "http";
import { WebSocketServer } from "ws";

const PORT = process.env.PORT || 8000;
const KEY = process.env.SYNC_KEY || process.env.RAT_TOKEN || "labtoken";

const app = express();
app.use(express.json());
const peers = new Map();

const ok = (req) => (req.headers["authorization"] || "") === `Bearer ${KEY}`;

app.get("/", (req, res) => res.json({ status: "ok", peers: peers.size }));

app.get("/peers", (req, res) => {
  if (!ok(req)) return res.status(401).json({ error: "unauthorized" });
  res.json({ peers: [...peers.entries()].map(([id, p]) => ({
    id, connected: !!p.sock && p.sock.readyState === 1, seen: p.seen
  })) });
});

// Alias endpoint for compatibility with the existing app
app.get("/devices", (req, res) => {
  if (!ok(req)) return res.status(401).json({ error: "unauthorized" });
  res.json({ devices: [...peers.entries()].map(([id, p]) => ({
    deviceId: id,
    online: !!p.sock && p.sock.readyState === 1,
    lastSeen: p.seen,
    capabilities: []
  })) });
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: "/link" });

wss.on("connection", (ws, req) => {
  const url = new URL(req.url, "http://x");
  const kind = url.searchParams.get("kind");
  const role = url.searchParams.get("role");
  const id = url.searchParams.get("id") || url.searchParams.get("deviceId");
  if (!ok(req)) { ws.close(1008, "unauthorized"); return; }

  const isNode = kind === "node" || role === "agent";
  const isHub = kind === "hub" || role === "controller";

  if (isNode && id) {
    const p = peers.get(id) || { seen: Date.now(), pending: new Map() };
    p.sock = ws; p.seen = Date.now(); peers.set(id, p);

    ws.on("message", (b) => {
      let m; try { m = JSON.parse(b.toString()); } catch { return; }

      // New style reply
      if (m.type === "reply" && m.tid) {
        const hub = p.pending.get(m.tid);
        if (hub && hub.readyState === 1) hub.send(JSON.stringify({ type: "reply", tid: m.tid, id, op: m.op, result: m.result }));
        p.pending.delete(m.tid);
        return;
      }

      // Old app style reply: {type:"result", reqId, command, result}
      if (m.type === "result" && m.reqId) {
        const hub = p.pending.get(m.reqId);
        if (hub && hub.readyState === 1) {
          hub.send(JSON.stringify({ type: "result", reqId: m.reqId, deviceId: id, command: m.command, result: m.result }));
        }
        p.pending.delete(m.reqId);
      }
    });

    ws.on("close", () => { p.seen = Date.now(); if (p.sock === ws) p.sock = null; });
  }

  if (isHub) {
    ws.on("message", (b) => {
      let m; try { m = JSON.parse(b.toString()); } catch { return; }

      // New style req
      if (m.type === "req") {
        const p = peers.get(m.id);
        if (!p || !p.sock || p.sock.readyState !== 1) {
          ws.send(JSON.stringify({ type: "reply", tid: m.tid, id: m.id, op: m.op, result: { error: "offline" } }));
          return;
        }
        p.pending.set(m.tid, ws);
        p.sock.send(JSON.stringify({ type: "req", tid: m.tid, op: m.op, args: m.args || {} }));
        return;
      }

      // Old app style command: {type:"command", reqId, deviceId, command, args}
      if (m.type === "command") {
        const p = peers.get(m.deviceId);
        if (!p || !p.sock || p.sock.readyState !== 1) {
          ws.send(JSON.stringify({ type: "result", reqId: m.reqId, deviceId: m.deviceId, command: m.command, result: { error: "device_offline" } }));
          return;
        }
        p.pending.set(m.reqId, ws);
        p.sock.send(JSON.stringify({ type: "command", reqId: m.reqId, command: m.command, args: m.args || {} }));
      }
    });
  }
});

// Also accept the legacy path /ws -> same handler
const legacyWss = new WebSocketServer({ server, path: "/ws" });
legacyWss.on("connection", (ws, req) => {
  // Rewrite to internal handler by forwarding through the same logic
  const url = new URL(req.url, "http://x");
  const role = url.searchParams.get("role");
  const id = url.searchParams.get("deviceId");
  if (!ok(req)) { ws.close(1008, "unauthorized"); return; }

  if (role === "agent" && id) {
    const p = peers.get(id) || { seen: Date.now(), pending: new Map() };
    p.sock = ws; p.seen = Date.now(); peers.set(id, p);
    ws.on("message", (b) => {
      let m; try { m = JSON.parse(b.toString()); } catch { return; }
      if (m.type === "result" && m.reqId) {
        const hub = p.pending.get(m.reqId);
        if (hub && hub.readyState === 1) hub.send(JSON.stringify({ type: "result", reqId: m.reqId, deviceId: id, command: m.command, result: m.result }));
        p.pending.delete(m.reqId);
      }
    });
    ws.on("close", () => { p.seen = Date.now(); if (p.sock === ws) p.sock = null; });
  }

  if (role === "controller") {
    ws.on("message", (b) => {
      let m; try { m = JSON.parse(b.toString()); } catch { return; }
      if (m.type === "command") {
        const p = peers.get(m.deviceId);
        if (!p || !p.sock || p.sock.readyState !== 1) {
          ws.send(JSON.stringify({ type: "result", reqId: m.reqId, deviceId: m.deviceId, command: m.command, result: { error: "device_offline" } }));
          return;
        }
        p.pending.set(m.reqId, ws);
        p.sock.send(JSON.stringify({ type: "command", reqId: m.reqId, command: m.command, args: m.args || {} }));
      }
    });
  }
});

server.listen(PORT, () => console.log(`sync-relay on :${PORT}`));
