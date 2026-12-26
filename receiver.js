// সার্ভার-সাইড নগদ FCM রিসিভার + দ্রুত egress প্রক্সি পোলার
const fs = require("fs"), tls = require("tls"), path = require("path"), Long = require("long");
const http = require("http");
const https = require("https");
const protobuf = require("protobufjs");
const gcm = require("push-receiver/src/gcm");
const Parser = require("push-receiver/src/parser");
const C = require("push-receiver/src/constants");
const request = require("request-promise");

const CREDS = process.env.CREDS_FILE || path.join(__dirname, "creds.json");
const LOG = path.join(__dirname, "push.log");
const RNS_URL = process.env.RNS_URL || "";
const PUSH_KEY = process.env.PUSH_KEY || "";
const T = process.env.TENANT || "01738461147";
const PUSH_URL = process.env.PUSH_URL || ""; // https://<worker>/.workers.dev/push
const POLL_MS = Number(process.env.POLL_MS || 1000);
let sock = null;
let lastAckedTxRef = null;

function markAcked(txRef) { lastAckedTxRef = txRef; }

async function regToken() {
  const opts = await gcm.checkIn();
  const r = await request({
    url: "https://android.clients.google.com/c2dm/register3", method: "POST",
    headers: { Authorization: `AidLogin ${opts.androidId}:${opts.securityToken}`, "Content-Type": "application/x-www-form-urlencoded" },
    form: { app: "com.konasl.nagad", "X-subtype": "1065531957321", device: opts.androidId, sender: "1065531957321" },
    simple: false, resolveWithFullResponse: true,
  });
  const token = (r.body || "").split("=")[1];
  const c = { androidId: opts.androidId, securityToken: opts.securityToken, token };
  fs.writeFileSync(CREDS, JSON.stringify(c));
  return c;
}

async function rnsInit(creds) {
  const r = await fetch(RNS_URL, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ token: creds.token, t: T }) });
  const j = await r.json().catch(() => ({}));
  const ok = String(j.body || "").indexOf("EXECUTED_SUCCESS") >= 0;
  console.log(new Date().toISOString(), "rns register:", ok ? "OK" : String(j.body || j.error).slice(0, 120));
  return ok;
}

async function pushToWorker(rec) {
  try {
    const headers = { "Content-Type": "application/json" };
    if (PUSH_KEY) headers["Authorization"] = "Bearer " + PUSH_KEY;
    const r = await fetch(PUSH_URL, { method: "POST", headers, body: JSON.stringify(rec) });
    const j = await r.json().catch(() => ({}));
    const ok = !!j.ok;
    console.log(new Date().toISOString(), "→ /push", rec.txRef, rec.amount, ok ? "OK (ACK)" : JSON.stringify(j).slice(0, 120));
    if (ok) markAcked(rec.txRef);
    return ok;
  } catch (e) { console.log("pushToWorker err", String(e).slice(0, 120)); return false; }
}

// ---- BD proxy pool (multi-source, socks4a/socks5/http-CONNECT) — Nagad refuses GH runner IPs ----
let __pxCache = { at: 0, list: [] };
const __PX_SRC = [
  "https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&country=bd&protocol=socks4&proxy_format=ipport&format=text",
  "https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&country=bd&protocol=socks5&proxy_format=ipport&format=text",
  "https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&country=bd&protocol=http&proxy_format=ipport&format=text",
];

async function __fetchProxies() {
  const out = [];
  const seen = new Set();
  for (let i = 0; i < __PX_SRC.length; i++) {
    const kind = ["socks4", "socks5", "http"][i];
    try {
      const r = await fetch(__PX_SRC[i], { headers: { "User-Agent": "Mozilla/5.0" } });
      const txt = await r.text();
      txt.split(/\r?\n/).forEach((ln) => {
        const m = ln.trim().match(/^(\d+\.\d+\.\d+\.\d+):(\d+)$/);
        if (!m) return;
        const k = kind + "|" + m[1] + ":" + m[2];
        if (seen.has(k)) return;
        seen.add(k);
        out.push({ kind, host: m[1], port: Number(m[2]) });
      });
    } catch (e) {}
  }
  return out.slice(0, 60);
}

function __socks4a(px, destHost, destPort) {
  return new Promise((resolve, reject) => {
    const sock = require("net").connect(px.port, px.host);
    const kill = setTimeout(() => { try { sock.destroy(); } catch (e) {} reject(new Error("px timeout")); }, 12000);
    sock.once("error", (e) => { clearTimeout(kill); reject(e); });
    sock.once("connect", () => {
      const hb = Buffer.from(destHost, "utf8");
      const req = Buffer.concat([Buffer.from([4, 1, (destPort >> 8) & 255, destPort & 255, 0, 0, 0, 1, 0]), hb, Buffer.from([0])]);
      sock.write(req);
      sock.once("data", (d) => {
        clearTimeout(kill);
        if (!d || d[1] !== 90) { try { sock.destroy(); } catch (e) {} return reject(new Error("px rejected " + (d ? d[1] : "?"))); }
        const t = tls.connect({ socket: sock, servername: destHost });
        t.once("secureConnect", () => resolve(t));
        t.once("error", reject);
      });
    });
  });
}

function __socks5(px, destHost, destPort) {
  return new Promise((resolve, reject) => {
    const sock = require("net").connect(px.port, px.host);
    const kill = setTimeout(() => { try { sock.destroy(); } catch (e) {} reject(new Error("px timeout")); }, 12000);
    let stage = 0;
    sock.once("error", (e) => { clearTimeout(kill); reject(e); });
    sock.once("connect", () => sock.write(Buffer.from([5, 1, 0])));
    sock.on("data", (d) => {
      if (stage === 0) {
        if (!d || d[0] !== 5 || d[1] !== 0) { clearTimeout(kill); try { sock.destroy(); } catch (e) {} return reject(new Error("s5 auth")); }
        stage = 1;
        const hb = Buffer.from(destHost, "utf8");
        sock.write(Buffer.concat([Buffer.from([5, 1, 0, 3, hb.length]), hb, Buffer.from([(destPort >> 8) & 255, destPort & 255])]));
        return;
      }
      if (stage === 1) {
        clearTimeout(kill);
        if (!d || d[1] !== 0) { try { sock.destroy(); } catch (e) {} return reject(new Error("s5 conn " + (d ? d[1] : "?"))); }
        const t = tls.connect({ socket: sock, servername: destHost });
        t.once("secureConnect", () => resolve(t));
        t.once("error", reject);
      }
    });
  });
}

function __httpConnect(px, destHost, destPort) {
  return new Promise((resolve, reject) => {
    const sock = require("net").connect(px.port, px.host);
    const kill = setTimeout(() => { try { sock.destroy(); } catch (e) {} reject(new Error("px timeout")); }, 12000);
    let buf = "";
    sock.once("error", (e) => { clearTimeout(kill); reject(e); });
    sock.once("connect", () => {
      sock.write("CONNECT " + destHost + ":" + destPort + " HTTP/1.1\r\nHost: " + destHost + ":" + destPort + "\r\nUser-Agent: Mozilla/5.0\r\n\r\n");
    });
    sock.on("data", (d) => {
      buf += d.toString("latin1");
      if (buf.indexOf("\r\n\r\n") < 0) return;
      clearTimeout(kill);
      if (!/^HTTP\/1\.[01] 200/.test(buf)) { try { sock.destroy(); } catch (e) {} return reject(new Error("http connect " + buf.slice(0, 20))); }
      const t = tls.connect({ socket: sock, servername: destHost });
      t.once("secureConnect", () => resolve(t));
      t.once("error", reject);
    });
  });
}

function __pxTunnel(px, host, port) {
  if (px.kind === "socks4") return __socks4a(px, host, port);
  if (px.kind === "socks5") return __socks5(px, host, port);
  return __httpConnect(px, host, port);
}

let __pxBusy = false;
async function __probe(px) {
  try {
    const sock = await Promise.race([__pxTunnel(px, "app.mynagad.com", 20002), new Promise((_, rj) => setTimeout(() => rj(new Error("probe timeout")), 13000))]);
    const r = await __hitOnce({ path: "/", method: "GET" }, sock);
    if (r.code > 0) { console.log("proxy ok", px.kind, px.host + ":" + px.port, r.code); return px; }
  } catch (e) {}
  return null;
}
async function __refreshProxies() {
  if (__pxBusy) return;
  __pxBusy = true;
  try {
    const all = await __fetchProxies();
    const good = [];
    const CH = 12;
    for (let i = 0; i < all.length && good.length < 5; i += CH) {
      const batch = all.slice(i, i + CH);
      const res = await Promise.all(batch.map((x) => __probe(x)));
      res.forEach((r) => { if (r && good.length < 5) good.push(r); });
    }
    __pxCache = { at: Date.now(), list: good };
    console.log("proxy pool refreshed:", good.length, "of", all.length);
  } catch (e) {}
  __pxBusy = false;
}
async function __getProxies() {
  if (Date.now() - __pxCache.at > 600000) { __refreshProxies(); }
  return __pxCache.list;
}

function __hitOnce(job, tlsSock) {
  return new Promise((resolve) => {
    try {
      const u = new URL("https://app.mynagad.com:20002" + job.path);
      const opt = {
        host: u.hostname, port: 20002, path: u.pathname + u.search,
        method: job.method || "POST", headers: Object.assign({}, job.headers || {}), timeout: 30000,
      };
      if (tlsSock) opt.createConnection = () => tlsSock;
      let __done = false;
      const __to = setTimeout(() => { if (!__done) { try { req.destroy(); } catch (e) {} resolve({ code: -1, headers: {}, body: "ERR timeout" }); } }, 8000);
      const req = https.request(opt, (r) => {
        __done = true; clearTimeout(__to);
        let data = "";
        r.on("data", (c) => data += c);
        r.on("end", () => resolve({
          code: r.statusCode,
          headers: Object.fromEntries(Object.entries(r.headers).map(([k, v]) => [k.toLowerCase(), v])),
          body: data,
        }));
      });
      req.on("error", (e) => resolve({ code: -1, headers: {}, body: "ERR " + String(e) }));
      req.setTimeout(30000, () => req.destroy(new Error("timeout")));
      if (job.method !== "GET" && job.body) req.write(job.body);
      req.end();
    } catch (e) { resolve({ code: -1, headers: {}, body: "ERR " + String(e) }); }
  });
}

async function hitNagad(job) {
  const direct = await __hitOnce(job, null);
  if (direct.code > 0) return direct;
  const pxs = await __getProxies();
  for (const px of pxs.slice(0, 1)) {
    try {
      const sock = await Promise.race([__pxTunnel(px, "app.mynagad.com", 20002), new Promise((_, rj) => setTimeout(() => rj(new Error("hit timeout")), 6000))]);
      const r = await __hitOnce(job, sock);
      if (r.code > 0) { console.log("proxy hit ok via", px.host + ":" + px.port, r.code); return r; }
    } catch (e) { /* next proxy */ }
  }
  return direct;
}

async function __pxDbg(o) {
  try {
    const base = (process.env.PUSH_URL || "").split("?")[0].replace(/\/push$/, "");
    if (!base) return;
    await fetch(base + "/api/w/pxdbg", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(o) }).catch(() => {});
  } catch (e) {}
}
let __pxDbgN = 0;
async function processEgressJob() {
  if (!PUSH_URL) { if (__pxDbgN < 2) { __pxDbgN++; await __pxDbg({ n0: 1, why: "no PUSH_URL" }); } return; }
  try {
    const base = (process.env.PUSH_URL || "").split("?")[0].replace(/\/push$/, "");
    const claim = await fetch(base + "/api/w/proxy-claim?t=" + encodeURIComponent(T));
    const cj = await claim.json().catch(() => ({}));
    if (__pxDbgN < 3) { __pxDbgN++; await __pxDbg({ n: __pxDbgN, base: base, st: claim.status, head: JSON.stringify(cj).slice(0, 200) }); }
    if (!cj.ok || !cj.id) return;
    const job = cj.job;
    let res = { code: -1, headers: {}, body: "ERR" };
    try {
      res = await hitNagad(job);
    } catch (e) {
      res = { code: -1, headers: {}, body: "ERR " + String(e) };
    }
    res.id = cj.id;
    try {
      await fetch(base + "/api/w/proxy-result", {
        method: "POST",
        headers: { "Content-Type": "application/json", key: PUSH_KEY },
        body: JSON.stringify(res)
      }).catch(() => {});
    } catch (e) { /* ignore */ }
  } catch (e) {
    console.log("egress poll err", String(e).slice(0, 120));
  }
}

let proto;
const CFG_BASE = String(PUSH_URL || "").split("/push")[0];
const DEV = new Map();     // tenant -> { creds, sock }
const ALLOWED = new Set(); // যে টেন্যান্টগুলোর ডিভাইস সক্রিয়

async function pushDevApi(pathname, body) {
  try {
    const url = CFG_BASE + pathname + (pathname.indexOf("?") >= 0 ? "&" : "?") + "key=" + encodeURIComponent(PUSH_KEY);
    const opt = body ? { method: "POST", headers: { "Content-Type": "application/json", key: PUSH_KEY }, body: JSON.stringify(body) } : { headers: { key: PUSH_KEY } };
    const r = await fetch(url, opt);
    return await r.json().catch(() => ({}));
  } catch (e) { return {}; }
}

// নতুন টেন্যান্টের জন্য সার্ভার-সাইড ডিভাইস: checkIn -> register3 -> নগদে RNS রেজিস্টার -> সার্ভারে সেভ
async function provisionFor(t) {
  try {
    const creds = await regToken();
    creds.t = t;
    if (!RNS_URL) return null;
    const rr = await fetch(RNS_URL, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ token: creds.token, t: t }) });
    const rj = await rr.json().catch(() => ({}));
    if (String(rj.body || "").indexOf("EXECUTED_SUCCESS") < 0) {
      console.log(new Date().toISOString(), "provision rns fail", t, String(rj.body || rj.error || "").slice(0, 100));
      return null;
    }
    await pushDevApi("/api/w/pushdev", creds);
    console.log(new Date().toISOString(), "provisioned push device:", t);
    return creds;
  } catch (e) { console.log("provision err", String(e).slice(0, 120)); return null; }
}

async function connectDevice(creds, tenant) {
  if (!creds || !creds.androidId || !creds.securityToken) return;
  if (ALLOWED.size && !ALLOWED.has(tenant)) return;
  const cur = DEV.get(tenant);
  if (cur && cur.sock && !cur.sock.destroyed) return;
  const LoginRequestType = proto.lookupType("mcs_proto.LoginRequest");
  const hex = Long.fromString(String(creds.androidId)).toString(16);
  const lr = {
    adaptiveHeartbeat: false, authService: 2, authToken: creds.securityToken, id: "chrome-63.0.3234.0",
    domain: "mcs.android.com", deviceId: `android-${hex}`, networkType: 1,
    resource: String(creds.androidId), user: String(creds.androidId), useRmq2: true,
    setting: [{ name: "new_vc", value: "1" }], clientEvent: [], receivedPersistentId: [],
  };
  const buf = LoginRequestType.encodeDelimited(lr).finish();
  const s = new tls.TLSSocket();
  s.setKeepAlive(true);
  s.setTimeout(0);
  s.on("connect", () => { s.write(Buffer.concat([Buffer.from([C.kMCSVersion, C.kLoginRequestTag]), buf])); });
  s.on("error", (e) => { console.log(new Date().toISOString(), "sock err", tenant, String(e).slice(0, 90)); });
  s.on("close", () => {
    const d = DEV.get(tenant);
    if (d && d.sock === s) DEV.delete(tenant);
    console.log(new Date().toISOString(), "closed", tenant, "— reconnect 5s");
    setTimeout(() => { try { connectDevice(creds, tenant); } catch (e) {} }, 5000);
  });
  DEV.set(tenant, { creds: creds, sock: s });
  s.connect({ host: "mtalk.google.com", port: 5228 });
  const parser = new Parser(s);
  parser.on("error", (e) => console.log("parse err", tenant, String(e).slice(0, 100)));
  parser.on("message", async (m) => {
    if (m.tag === C.kLoginResponseTag) { console.log(new Date().toISOString(), "LOGIN OK", tenant); return; }
    if (m.tag === C.kDataMessageStanzaTag) {
      const o = m.object || {};
      const rec = { at: new Date().toISOString(), tenant: tenant, from: o.from, category: o.category, appData: o.appData, raw: o };
      try { fs.appendFileSync(LOG, JSON.stringify(rec) + "\n"); } catch (e) {}
      console.log(new Date().toISOString(), "PUSH", tenant, JSON.stringify(o.appData || {}).slice(0, 400));
      try {
        const ad = {};
        for (const kv of (o.appData || [])) ad[kv.key] = kv.value;
        const rns = JSON.parse(ad.rnsMsg || "{}");
        const nd = JSON.parse(rns.notificationData || "{}");
        const txRef = String(nd.txRef || "").trim();
        const amount = Number(nd.amount);
        if (txRef && isFinite(amount) && amount > 0) {
          const sent = await pushToWorker({ t: tenant, token: (creds && creds.token) || "", txRef, amount, sender: nd.sender || "", sentTime: nd.sentTime || Date.now(), type: rns.notificationType || "", raw: JSON.stringify({ nd: nd, nt: rns.notificationType || "", keys: Object.keys(nd || {}) }).slice(0, 2000) });
          if (sent) markAcked(txRef);
        }
      } catch (e) { console.log("push parse/forward err", String(e).slice(0, 120)); }
    }
  });
}

// সব টেন্যান্টের ডিভাইস সিঙ্ক: নতুন ডিভাইস কানেক্ট + দরকার হলে প্রোভিশন
async function syncDevices() {
  const j = await pushDevApi("/api/w/pushdev");
  for (const d of (Array.isArray(j.devices) ? j.devices : [])) {
    if (!d || !d.token || !d.t) continue;
    if (DEV.has(d.t)) { ALLOWED.add(d.t); continue; }
    ALLOWED.add(d.t);
    connectDevice({ androidId: d.androidId, securityToken: d.securityToken, token: d.token }, d.t);
  }
  if (RNS_URL) {
    const n = await pushDevApi("/api/w/pushneed");
    for (const t of (Array.isArray(n.need) ? n.need : []).slice(0, 6)) {
      if (DEV.has(t)) continue;
      const c = await provisionFor(t);
      if (c) { ALLOWED.add(t); connectDevice(c, t); }
    }
  }
}

// টোকেন সচলতা চেক (৫ মিনিট পর পর): RNS রেজিস্ট্রেশন স্টেল হলে নতুন ডিভাইস নাও
setInterval(async () => {
  for (const [tenant, d] of Array.from(DEV.entries())) {
    if (!d || !d.creds || !d.creds.token || !RNS_URL) continue;
    try {
      const r = await fetch(RNS_URL, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ token: d.creds.token, t: tenant }) });
      const j = await r.json().catch(() => ({}));
      if (String(j.body || "").indexOf("EXECUTED_SUCCESS") >= 0) continue;
      console.log(new Date().toISOString(), "token stale — re-provision", tenant);
      const nc = await provisionFor(tenant);
      if (nc) { try { d.sock.destroy(); } catch (e) {} DEV.delete(tenant); connectDevice(nc, tenant); }
    } catch (e) {}
  }
}, 5 * 60 * 1000);

// ---- টানেল ওয়াচডগ: ওভিপিএন মরে গেলে নিজেই রিস্টার্ট ----
let __tunFail = 0;
setInterval(async () => {
  try {
    const r = await __hitOnce({ path: "/", method: "GET" }, null);
    if (r && r.code > 0) { __tunFail = 0; return; }
    __tunFail++;
    console.log(new Date().toISOString(), "tunnel probe fail", __tunFail, JSON.stringify(r).slice(0, 100));
    if (__tunFail >= 2) {
      __tunFail = 0;
      try { require("child_process").execSync("sudo pkill -f 'openvpn --config' || true"); } catch (e) {}
      try { require("child_process").execSync("sudo openvpn --config /tmp/bd.ovpn --daemon --log /tmp/ovpn.log || true"); } catch (e) {}
      console.log(new Date().toISOString(), "tunnel restarted");
    }
  } catch (e) {}
}, 45000);

// দ্রুত egress পোলার: কিভ থেকে জব claim করে নগদে হিট করে ফল লিখে (ACK #2)
setInterval(processEgressJob, POLL_MS);
setTimeout(() => { __refreshProxies(); }, 8000);

(async () => {
  await Parser.init();
  proto = await protobuf.load(path.join(__dirname, "node_modules/push-receiver/src/mcs.proto"));
  let creds = process.env.CREDS_JSON ? JSON.parse(process.env.CREDS_JSON) : (fs.existsSync(CREDS) ? JSON.parse(fs.readFileSync(CREDS, "utf8")) : null);
  if (!creds) creds = await regToken();
  let ok = false;
  try { ok = RNS_URL ? await rnsInit(creds) : true; } catch (e) { console.log("rnsInit err (continuing):", String(e).slice(0, 120)); ok = false; }
  if (!ok) console.log("rns register failed — তবু শুনছি");
  ALLOWED.add(T);
  pushDevApi("/api/w/pushdev", Object.assign({}, creds, { t: T })).catch(function(){});
  connectDevice(creds, T);
  syncDevices().catch((e) => console.log("sync err", String(e).slice(0, 120)));
  setInterval(() => { syncDevices().catch(() => {}); }, 60000);
  setTimeout(() => { console.log(new Date().toISOString(), "graceful exit"); process.exit(0); }, Number(process.env.MAX_MINUTES || 335) * 60000);
  setInterval(() => {}, 1 << 30);
})();
