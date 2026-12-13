// ---------------------------------------------------------------------------
// Sophie voice agent: minimal inbound server.
//
//   POST /incoming-call   Twilio voice webhook -> TwiML that opens a Media Stream
//   WS   /media-stream    Twilio Media Stream <-> PipelineSession (STT -> Claude -> TTS)
//   GET  /healthz
//
// Point your Twilio number's "A call comes in" webhook at
//   https://<PUBLIC_URL>/incoming-call   (HTTP POST)
// ---------------------------------------------------------------------------
import "dotenv/config";
import crypto from "node:crypto";
import http from "node:http";
import express from "express";
import twilio from "twilio";
import { WebSocketServer, WebSocket } from "ws";

import { PipelineSession } from "./lib/pipeline.js";
import { buildSystemPrompt, loadPersona } from "./lib/prompt.js";
import { TOOL_DEFINITIONS } from "./config.js";

const {
  PORT = 5050,
  PUBLIC_URL,
  TWILIO_ACCOUNT_SID,
  TWILIO_AUTH_TOKEN,
  DEEPGRAM_API_KEY,
  ANTHROPIC_API_KEY,
  PERSONA_FILE = "examples/dental-receptionist/persona.md",
  BUSINESS_TIMEZONE = "Europe/London",
  TTS_VOICE = "aura-2-pandora-en",
  SKIP_TWILIO_SIGNATURE = "",
} = process.env;

for (const [k, v] of Object.entries({ PUBLIC_URL, DEEPGRAM_API_KEY, ANTHROPIC_API_KEY, TWILIO_AUTH_TOKEN })) {
  if (!v) { console.error(`Missing ${k} in .env (see .env.example)`); process.exit(1); }
}

const persona = loadPersona(PERSONA_FILE);
const twilioClient = TWILIO_ACCOUNT_SID ? twilio(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN) : null;
const streamTokens = new Map();   // one-time token -> expiry; only streams we started may connect

const app = express();
app.use(express.urlencoded({ extended: false }));

app.get("/healthz", (_req, res) => res.json({ ok: true }));

app.post("/incoming-call", (req, res) => {
  // Reject requests that did not come from Twilio.
  const valid = SKIP_TWILIO_SIGNATURE === "1" || twilio.validateRequest(
    TWILIO_AUTH_TOKEN, req.get("X-Twilio-Signature") || "", `${PUBLIC_URL}/incoming-call`, req.body);
  if (!valid) return res.status(403).send("invalid signature");

  const token = crypto.randomBytes(16).toString("hex");
  streamTokens.set(token, Date.now() + 60_000);
  const wsUrl = PUBLIC_URL.replace(/^http/, "ws") + "/media-stream";
  res.type("text/xml").send(`<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="${wsUrl}">
      <Parameter name="token" value="${token}" />
      <Parameter name="from" value="${(req.body.From || "").replace(/[^+\d]/g, "")}" />
    </Stream>
  </Connect>
</Response>`);
});

const server = http.createServer(app);
const wss = new WebSocketServer({ noServer: true });
server.on("upgrade", (req, socket, head) => {
  if (new URL(req.url, "http://x").pathname !== "/media-stream") return socket.destroy();
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit("connection", ws));
});

wss.on("connection", (twilioWs) => {
  const call = { streamSid: null, callSid: null, from: "", ending: false, transcript: [], details: {} };
  let session = null;

  const send = (msg) => { if (twilioWs.readyState === WebSocket.OPEN) twilioWs.send(JSON.stringify(msg)); };

  async function hangUpWhenQuiet() {
    // Let the goodbye finish playing before the line drops.
    const started = Date.now();
    while (session?.isSpeaking() && Date.now() - started < 15_000) await new Promise((r) => setTimeout(r, 200));
    await new Promise((r) => setTimeout(r, 1200));   // Twilio's own playback buffer
    if (twilioClient && call.callSid) {
      await twilioClient.calls(call.callSid).update({ status: "completed" }).catch((e) => console.error("hangup failed:", e.message));
    } else {
      twilioWs.close();
    }
  }

  // Tool implementations. Replace the console logs with your booking system / CRM / email.
  const toolRouter = {
    save_caller_details: async (args) => { Object.assign(call.details, args); console.log("📝 details", args); return { ok: true }; },
    book_appointment: async (args) => { console.log("📅 appointment request", args); return { ok: true, status: "requested", note: "Tell the caller the team will confirm by text." }; },
    take_message: async (args) => { console.log("✉️  message", args); return { ok: true }; },
    end_call: async (args) => {
      console.log("📴 end_call", args?.reason || "");
      call.ending = true;
      hangUpWhenQuiet();          // not awaited: the tool returns at once, the hangup waits for silence
      return { ok: true };
    },
  };

  twilioWs.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    if (msg.event === "start") {
      const params = msg.start.customParameters || {};
      const exp = streamTokens.get(params.token);
      streamTokens.delete(params.token);
      if (!exp || exp < Date.now()) { console.warn("rejected media stream without a valid token"); return twilioWs.close(); }
      call.streamSid = msg.start.streamSid;
      call.callSid = msg.start.callSid;
      call.from = params.from || "";
      console.log(`📞 call ${call.callSid} from ${call.from ? call.from.slice(0, -4) + "****" : "unknown"}`);

      session = new PipelineSession({
        deepgramApiKey: DEEPGRAM_API_KEY,
        ttsProvider: "deepgram",
        voice: TTS_VOICE,
        systemPrompt: buildSystemPrompt(persona, { timeZone: BUSINESS_TIMEZONE }),
        tools: TOOL_DEFINITIONS,
        llmProvider: "anthropic",
        onAudio: (payload) => send({ event: "media", streamSid: call.streamSid, media: { payload } }),
        onTranscript: (entry) => {
          call.transcript.push(entry);
          console.log(entry.role === "user" ? `👤 ${entry.text}` : `🤖 ${entry.text}`);
        },
        // Caller barged in: flush the audio Twilio has buffered so Sophie stops instantly.
        // Not while hanging up, so the goodbye is never cut off.
        onInterrupt: () => { if (!call.ending) send({ event: "clear", streamSid: call.streamSid }); },
        onError: (err) => console.error("pipeline error:", err?.message || err),
      });
      session.preconnectDeepgram();
      session.setContext("__inbound__");
      session.setEngineContext({ direction: "inbound", toolRouter });
      session.start().catch((e) => console.error("session start failed:", e.message));
    } else if (msg.event === "media" && session) {
      session.feedAudio(msg.media.payload);
    } else if (msg.event === "stop") {
      console.log("⏹  stream stopped");
    }
  });

  twilioWs.on("close", () => {
    session?.close();
    console.log(`🔌 call ended (${call.transcript.length} transcript lines)`);
    // Persist call.transcript / call.details here if you need them. Mind your data-protection obligations.
  });
  twilioWs.on("error", (e) => console.error("twilio ws error:", e.message));
});

setInterval(() => { const now = Date.now(); for (const [t, exp] of streamTokens) if (exp < now) streamTokens.delete(t); }, 60_000).unref();

server.listen(PORT, () => console.log(`Sophie listening on :${PORT} — webhook: ${PUBLIC_URL}/incoming-call`));
