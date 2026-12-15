// ALMA stream proxy: GET /stream/:messageId -> video from your Telegram channel (supports seeking)
const express = require("express");
const bigInt = require("big-integer");
const { TelegramClient, Api } = require("telegram");
const { StringSession } = require("telegram/sessions");
const { NewMessage } = require("telegram/events");

const clean = v => String(v || "").replace(/\s+/g, "").replace(/^["']+|["']+$/g, "");
const API_ID = parseInt(clean(process.env.API_ID), 10);
const API_HASH = clean(process.env.API_HASH);
const BOT_TOKEN = clean(process.env.BOT_TOKEN);
console.log(`Config check: API_ID=${API_ID}, API_HASH length=${API_HASH.length} (should be 32), bot id=${BOT_TOKEN.split(":")[0]}, token length=${BOT_TOKEN.length} (usually 46)`);
const CHANNEL = String(process.env.CHANNEL_ID || "-1005729573868").replace(/^-100/, "");
const CHUNK = 512 * 1024;
const CH_HASH = clean(process.env.CHANNEL_HASH);
let learned = "";

const app = express();
app.use((req, res, next) => {
  res.set("Access-Control-Allow-Origin", "*");
  res.set("Access-Control-Expose-Headers", "Content-Range,Accept-Ranges,Content-Length");
  next();
});

const client = new TelegramClient(new StringSession(""), API_ID, API_HASH, { connectionRetries: 5 });
const ready = client.start({ botAuthToken: BOT_TOKEN }).then(() => console.log("Telegram connected"));
ready.catch(e => console.error("Telegram login failed:", e.message));

const peer = () => new Api.InputPeerChannel({ channelId: bigInt(CHANNEL), accessHash: bigInt(learned || CH_HASH || "0") });

// Telegram gives bots a channel's access key only when they see a post in it.
client.addEventHandler(async ev => {
  try {
    const m = ev.message;
    if (!m) return;
    const pid = m.peerId;
    console.log("Saw a message from " + (pid && pid.channelId ? "channel " + pid.channelId : pid && pid.userId ? "user " + pid.userId : "unknown chat"));
    let ch = null;
    if (pid && pid.channelId && String(pid.channelId) === CHANNEL) ch = await m.getChat();
    else if (m.fwdFrom && m.fwdFrom.fromId && m.fwdFrom.fromId.channelId && String(m.fwdFrom.fromId.channelId) === CHANNEL && m.forward) ch = m.forward.chat || await m.forward.getChat();
    if (ch && ch.accessHash) {
      learned = String(ch.accessHash);
      console.log("CHANNEL_HASH learned: " + learned + "  (save this in Render as CHANNEL_HASH)");
    }
  } catch (e) { console.error("hash learn failed:", e.message); }
}, new NewMessage({}));

app.get(["/", "/health"], (req, res) => res.send("ALMA stream proxy is running"));

app.get("/stream/:id", async (req, res) => {
  try {
    await ready;
    const id = parseInt(String(req.params.id).replace(/\D/g, ""), 10);
    if (!id) return res.status(400).send("Bad message id");
    const [msg] = await client.getMessages(peer(), { ids: [id] });
    if (!msg || !msg.media || !msg.document) return res.status(404).send("No video in message " + id);

    const doc = msg.document;
    const total = Number(doc.size.toString());
    let start = 0, end = total - 1;
    const m = /bytes=(\d*)-(\d*)/.exec(req.headers.range || "");
    if (m) {
      if (m[1] !== "") { start = parseInt(m[1], 10); if (m[2] !== "") end = Math.min(parseInt(m[2], 10), total - 1); }
      else if (m[2] !== "") start = Math.max(0, total - parseInt(m[2], 10));
    }
    if (start >= total || start > end) { res.set("Content-Range", `bytes */${total}`); return res.status(416).end(); }

    res.status(m ? 206 : 200);
    res.set({ "Content-Type": doc.mimeType || "video/mp4", "Accept-Ranges": "bytes", "Content-Length": end - start + 1 });
    if (m) res.set("Content-Range", `bytes ${start}-${end}/${total}`);

    const aligned = Math.floor(start / CHUNK) * CHUNK;
    let skip = start - aligned, remaining = end - start + 1, closed = false;
    req.on("close", () => { closed = true; });
    const it = client.iterDownload({ file: msg.media, offset: bigInt(aligned), requestSize: CHUNK, limit: Math.ceil((remaining + skip) / CHUNK) });
    for await (const chunk of it) {
      if (closed || remaining <= 0) break;
      let b = chunk;
      if (skip) { b = b.subarray(skip); skip = 0; }
      if (b.length > remaining) b = b.subarray(0, remaining);
      remaining -= b.length;
      if (!res.write(b)) await new Promise(r => res.once("drain", r));
    }
    res.end();
  } catch (e) {
    console.error("stream error:", e.message);
    if (!res.headersSent) res.status(500).send("Stream error: " + (/CHANNEL_INVALID|CHANNEL_PRIVATE|PEER_ID_INVALID/.test(e.message) && !(learned || CH_HASH) ? "The bot has not seen the channel yet. Make sure it is an admin, post any message in the channel, then try again. (" + e.message + ")" : e.message)); else res.end();
  }
});

// Backup: if CHANNEL_USERNAME is set (channel temporarily public), resolve the channel by name.
ready.then(async () => {
  const u = clean(process.env.CHANNEL_USERNAME).replace(/^@/, "");
  if (!u) return;
  try {
    const ent = await client.getEntity(u);
    if (ent && ent.accessHash) {
      learned = String(ent.accessHash);
      console.log("Resolved @" + u + " -> channel id " + ent.id + " (CHANNEL_ID should end with this number)");
      console.log("CHANNEL_HASH learned: " + learned + "  (save this in Render as CHANNEL_HASH)");
    }
  } catch (e) { console.error("username resolve failed:", e.message); }
}).catch(() => {});

app.listen(process.env.PORT || 3000, () => console.log("Listening"));
