// সার্ভার-সাইড নগদ FCM রিসিভার (টেস্ট): mtalk কানেকশন ধরে পুশ ধরে push.log-এ লেখে
const fs = require("fs"), tls = require("tls"), path = require("path"), Long = require("long");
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
const PUSH_URL = process.env.PUSH_URL || "";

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
    const r = await fetch(PUSH_URL, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(rec) });
    const j = await r.json().catch(() => ({}));
    console.log(new Date().toISOString(), "→ /push", rec.txRef, rec.amount, j.ok ? "OK" : JSON.stringify(j).slice(0, 120));
  } catch (e) { console.log("pushToWorker err", String(e).slice(0, 120)); }
}

let proto;
async function connect(creds) {
  const LoginRequestType = proto.lookupType("mcs_proto.LoginRequest");
  const hex = Long.fromString(String(creds.androidId)).toString(16);
  const lr = {
    adaptiveHeartbeat: false, authService: 2, authToken: creds.securityToken, id: "chrome-63.0.3234.0",
    domain: "mcs.android.com", deviceId: `android-${hex}`, networkType: 1,
    resource: String(creds.androidId), user: String(creds.androidId), useRmq2: true,
    setting: [{ name: "new_vc", value: "1" }], clientEvent: [], receivedPersistentId: [],
  };
  const buf = LoginRequestType.encodeDelimited(lr).finish();
  const sock = new tls.TLSSocket();
  sock.setKeepAlive(true);
  sock.setTimeout(0);
  sock.on("connect", () => {
    sock.write(Buffer.concat([Buffer.from([C.kMCSVersion, C.kLoginRequestTag]), buf]));
  });
  sock.on("error", (e) => { console.log(new Date().toISOString(), "sock err", String(e).slice(0, 100)); });
  sock.on("close", () => { console.log(new Date().toISOString(), "closed — reconnect 5s"); setTimeout(() => connect(creds), 5000); });
  sock.connect({ host: "mtalk.google.com", port: 5228 });
  const parser = new Parser(sock);
  parser.on("error", (e) => console.log("parse err", String(e).slice(0, 100)));
  parser.on("message", async (m) => {
    if (m.tag === C.kLoginResponseTag) { console.log(new Date().toISOString(), "LOGIN OK"); return; }
    if (m.tag === C.kDataMessageStanzaTag) {
      const o = m.object || {};
      const rec = { at: new Date().toISOString(), from: o.from, category: o.category, appData: o.appData, raw: o };
      fs.appendFileSync(LOG, JSON.stringify(rec) + "\n");
      console.log(new Date().toISOString(), "PUSH", JSON.stringify(o.appData || {}).slice(0, 600));
      // rnsMsg → notificationData → /push (worker KV)
      try {
        const ad = {};
        for (const kv of (o.appData || [])) ad[kv.key] = kv.value;
        const rns = JSON.parse(ad.rnsMsg || "{}");
        const nd = JSON.parse(rns.notificationData || "{}");
        const txRef = String(nd.txRef || "").trim();
        const amount = Number(nd.amount);
        if (txRef && isFinite(amount) && amount > 0) {
          await pushToWorker({ t: T, txRef, amount, sender: nd.sender || "", sentTime: nd.sentTime || Date.now(), type: rns.notificationType || "" });
        }
      } catch (e) { console.log("push parse/forward err", String(e).slice(0, 120)); }
    }
  });
}

(async () => {
  await Parser.init();
  proto = await protobuf.load(path.join(__dirname, "node_modules/push-receiver/src/mcs.proto"));
  let creds = process.env.CREDS_JSON ? JSON.parse(process.env.CREDS_JSON) : (fs.existsSync(CREDS) ? JSON.parse(fs.readFileSync(CREDS, "utf8")) : null);
  if (!creds) creds = await regToken();
  const ok = RNS_URL ? await rnsInit(creds) : true;
  if (!ok) console.log("rns register failed — তবু শুনছি");
  connect(creds);
  // ৬ ঘণ্টার বেশি টিকিয়ে রাখার দরকার নেই এই টেস্টে; প্রতি ৫ মিনিটে heartbeat প্রেরণ
  // GH Actions জব-লিমিট (৬ ঘণ্টা) শেষ হওয়ার আগেই নিজে থেকে বন্ধ হয়ে যাই
  setTimeout(() => { console.log(new Date().toISOString(), "graceful exit"); process.exit(0); }, Number(process.env.MAX_MINUTES || 335) * 60000);
  setInterval(() => {}, 1 << 30);
})();
