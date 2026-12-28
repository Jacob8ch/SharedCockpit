// relay/src/worker.js
import { DurableObject } from "cloudflare:workers";

// app/src/relay-core.js
var MAX_PEERS = 4;
var MAX_MESSAGE = 512 * 1024;
var Room = class {
  constructor(saved) {
    this.peers = /* @__PURE__ */ new Map();
    this.pf = saved?.pf ?? null;
    this.epoch = saved?.epoch ?? 0;
    this.onSave = null;
  }
  save() {
    this.onSave?.({ pf: this.pf, epoch: this.epoch });
  }
  send(conn, msg) {
    try {
      conn.send("!" + JSON.stringify(msg));
    } catch {
    }
  }
  broadcast(msg, except) {
    for (const p of this.peers.values()) if (p.conn !== except) this.send(p.conn, msg);
  }
  list() {
    return [...this.peers].map(([id, p]) => ({ id, name: p.name, meta: p.meta }));
  }
  // Used when a hibernated relay wakes up with sockets already attached.
  restore(conn, id, name, meta) {
    conn.peerId = id;
    this.peers.set(id, { conn, name, meta });
  }
  message(conn, data) {
    if (typeof data !== "string" || data.length > MAX_MESSAGE) return;
    if (data[0] !== "!") {
      if (!conn.peerId) return;
      for (const p of this.peers.values()) if (p.conn !== conn) {
        try {
          p.conn.send(data);
        } catch {
        }
      }
      return;
    }
    let m;
    try {
      m = JSON.parse(data.slice(1));
    } catch {
      return;
    }
    if (!m || typeof m !== "object") return;
    if (m.t === "ping") return this.send(conn, { t: "pong", ts: m.ts });
    if (m.t === "hello") return this.hello(conn, m);
    if (!conn.peerId) return;
    if (m.t === "meta") {
      const p = this.peers.get(conn.peerId);
      p.meta = m.meta;
      conn.saveAttachment?.(conn.peerId, p.name, p.meta);
      return this.broadcast({ t: "peer", id: conn.peerId, name: p.name, meta: p.meta }, conn);
    }
    if (m.t === "claim") {
      const target = m.to && this.peers.has(m.to) ? m.to : conn.peerId;
      if (m.epoch !== this.epoch) return this.send(conn, { t: "pf", id: this.pf, epoch: this.epoch, why: "late" });
      this.pf = target;
      this.epoch++;
      this.save();
      return this.broadcast({ t: "pf", id: this.pf, epoch: this.epoch, why: String(m.why || "button").slice(0, 20) });
    }
  }
  hello(conn, m) {
    const id = String(m.id || "").slice(0, 40);
    if (!id) return;
    const old = this.peers.get(id);
    if (!old && this.peers.size >= MAX_PEERS) {
      this.send(conn, { t: "full" });
      return conn.close?.(4001, "full");
    }
    if (m.join && !this.pf && this.peers.size === 0) {
      this.send(conn, { t: "noroom" });
      return conn.close?.(4004, "noroom");
    }
    if (old && old.conn !== conn) {
      old.conn.peerId = null;
      try {
        old.conn.close(4e3, "replaced");
      } catch {
      }
    }
    const name = String(m.name || "Pilot").slice(0, 40);
    conn.peerId = id;
    conn.saveAttachment?.(id, name, m.meta);
    this.peers.set(id, { conn, name, meta: m.meta });
    if (m.pf && m.epoch > this.epoch) {
      this.pf = m.pf;
      this.epoch = m.epoch;
      this.save();
    }
    if (!this.pf) {
      this.pf = id;
      this.epoch++;
      this.save();
    }
    this.send(conn, { t: "welcome", you: id, pf: this.pf, epoch: this.epoch, peers: this.list().filter((p) => p.id !== id) });
    this.broadcast({ t: "peer", id, name, meta: m.meta, joined: true }, conn);
  }
  close(conn) {
    const id = conn.peerId;
    if (!id || this.peers.get(id)?.conn !== conn) return;
    this.peers.delete(id);
    this.broadcast({ t: "bye", id });
  }
};
function cleanCode(s) {
  const t = String(s || "").toUpperCase().replace(/[^A-Z0-9]/g, "").replace(/[0O]/g, "Q").replace(/[1I]/g, "L");
  return t.length === 8 ? t.slice(0, 4) + "-" + t.slice(4) : null;
}

// relay/src/worker.js
var worker_default = {
  async fetch(req, env) {
    const url = new URL(req.url), code = cleanCode(url.pathname.split("/r/")[1]);
    if (!code || req.headers.get("Upgrade") !== "websocket") {
      return new Response(`Your Shared Cockpit meeting point is running.

In the app, open Settings and paste this as the meeting point:

${url.host}
`, { headers: { "content-type": "text/plain; charset=utf-8" } });
    }
    return env.COCKPIT.get(env.COCKPIT.idFromName(code)).fetch(req);
  }
};
var Cockpit = class extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.blockConcurrencyWhile(async () => {
      this.room = new Room(await ctx.storage.get("room"));
      this.room.onSave = (s) => {
        ctx.storage.put("room", s);
        ctx.storage.setAlarm(Date.now() + 24 * 36e5);
      };
      this.conns = /* @__PURE__ */ new Map();
      for (const ws of ctx.getWebSockets()) {
        const a = ws.deserializeAttachment();
        const c = this.wrap(ws);
        if (a) this.room.restore(c, a.id, a.name, a.meta);
      }
    });
  }
  wrap(ws) {
    let c = this.conns.get(ws);
    if (!c) this.conns.set(ws, c = {
      peerId: null,
      send: (d) => ws.send(d),
      close: (code, why) => ws.close(code, why),
      saveAttachment: (id, name, meta) => {
        try {
          ws.serializeAttachment({ id, name, meta });
        } catch {
          ws.serializeAttachment({ id, name });
        }
      }
    });
    return c;
  }
  fetch() {
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server);
    return new Response(null, { status: 101, webSocket: client });
  }
  webSocketMessage(ws, data) {
    this.room.message(this.wrap(ws), data);
  }
  webSocketClose(ws) {
    this.room.close(this.wrap(ws));
    this.conns.delete(ws);
    try {
      ws.close();
    } catch {
    }
  }
  webSocketError(ws) {
    this.webSocketClose(ws);
  }
  async alarm() {
    if (this.ctx.getWebSockets().length) return this.ctx.storage.setAlarm(Date.now() + 24 * 36e5);
    await this.ctx.storage.deleteAll();
    this.room.pf = null;
    this.room.epoch = 0;
  }
};
export {
  Cockpit,
  worker_default as default
};
