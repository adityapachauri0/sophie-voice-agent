// ============================================================================
// Real-time Voice Pipeline: Deepgram STT -> OpenRouter LLM -> ElevenLabs TTS
// ============================================================================
// Replaces OpenAI's Realtime API with three cheaper services for lower cost
// while maintaining low-latency voice conversations.
//
// Usage:
//   const session = new PipelineSession({ ...config, onAudio, onTranscript });
//   session.start();
//   session.feedAudio(base64UlawChunk);
//   session.close();
// ============================================================================

import WebSocket from "ws";
import { createSophieHandler } from "./agent-adapter.js";
import { CACHE_BREAK } from "./prompt.js";
import { TOOL_DEFINITIONS } from "../config.js";

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------
const DEEPGRAM_WS_URL = "wss://api.deepgram.com/v1/listen";
const DEEPGRAM_PARAMS = new URLSearchParams({
  encoding: "mulaw",
  sample_rate: "8000",
  channels: "1",
  model: "nova-2",
  language: process.env.STT_LANGUAGE || "en-GB",
  punctuate: "true",
  smart_format: "true",           // improves number/postcode/email formatting
  // Jun 19 2026: lowered endpointing 750->625 and utterance_end 1500->1100 to
  // cut reply latency -- the 1500ms wait was the single biggest contributor to
  // dead-air (caller hears 3-5s silence -> says "Hello?" -> hangs up). Safe now
  // that background-noise "Hello?" blips are content-gated at the ENGINE level:
  // deterministic-intro phases re-prompt on a backchannel instead of advancing,
  // and BARGE_RMS_GATE + STT_CONFIDENCE_THRESHOLD reject noise WITHOUT latency.
  // (Was 750/1500 on Jun 17 when noise was fought purely in the time-domain.)
  // Jun 23 2026: endpointing 625->475->375 to cut reply latency. If she starts
  // clipping callers mid-sentence, nudge back up toward 450-500.
  endpointing: "375",
  utterance_end_ms: "1100",
  interim_results: "true",
  vad_events: "true",
  // Domain words to boost (e.g. "Invisalign:2,hygienist:1"). Set DEEPGRAM_KEYWORDS in .env.
  keywords: process.env.DEEPGRAM_KEYWORDS || "",
});

// Minimum confidence threshold for STT transcripts. Background noise (TV,
// music, traffic, wind) typically scores 0.3-0.6. Real directed speech is
// 0.75+. Transcripts below this threshold are dropped as interference.
if (!DEEPGRAM_PARAMS.get("keywords")) DEEPGRAM_PARAMS.delete("keywords");

const STT_CONFIDENCE_THRESHOLD = 0.55;

// u-law -> 16-bit linear decode table (G.711), used to measure inbound audio
// energy for the barge gate below.
const ULAW_DECODE = (() => {
  const t = new Int16Array(256);
  for (let i = 0; i < 256; i++) {
    const u = ~i & 0xff;
    let mant = ((u & 0x0f) << 3) + 0x84;
    mant <<= (u & 0x70) >> 4;
    t[i] = (u & 0x80) ? (0x84 - mant) : (mant - 0x84);
  }
  return t;
})();

// Barge energy gate (Jun 16): a transcribed barge only interrupts Sophie if the
// caller's recent inbound audio RMS (16-bit linear) exceeded this. Faint
// background noise that Deepgram still transcribes scores low and is suppressed,
// so it can no longer chop Sophie mid-sentence. Tunable via env; logs each decision.
const BARGE_RMS_GATE = Number(process.env.BARGE_RMS_GATE || 500);

// ── Echo diagnostic (Jun 24) ────────────────────────────────────────────────
// MEASUREMENT-ONLY instrumentation to settle ONE open question before any echo
// cancellation is built: while Sophie is speaking, is HER OWN voice present in
// the caller's inbound (read) stream, and if so is it a DIGITAL loopback
// (near-identical copy, small fixed delay → trivial frame subtraction) or
// ACOUSTIC echo (delayed, band-limited, jittery → needs adaptive AEC)? Enable
// per-call with ECHO_DIAG=1. This is PURE OBSERVATION — it never alters the
// audio fed to Deepgram or the barge logic, only logs [EchoDiag] lines. Off by
// default = a single boolean check in the hot inbound path. FreeSWITCH only
// (linear16); the Twilio path is µ-law and not the production target.
const ECHO_DIAG = process.env.ECHO_DIAG === "1";
const ECHO_DIAG_DECIM = 4;          // 16kHz → 4kHz decimation for cheap correlation
const ECHO_DIAG_RATE = 16000 / ECHO_DIAG_DECIM; // 4000 Hz effective
const ECHO_DIAG_MAXLAG_MS = 2000;   // search up to 2s back (long-haul PSTN worst case)
const ECHO_DIAG_WIN_MS = 80;        // inbound analysis window per measurement
const ECHO_DIAG_REF_MS = 2600;      // sent-audio history kept for the lag search
const ECHO_DIAG_PERIOD_MS = 500;    // throttle: at most ~2 measurements/sec
const ECHO_DIAG_SUMMARY_EVERY = 6;  // print a rolling verdict every N measurements

// Engine "thinking" fillers, pre-cached here for zero-latency playback. The
// engine yields one of these before each slow LLM turn so there's no dead air;
// caching them makes that beat instant. MUST match LLM_FILLERS in
// sophie-engine/index.js for the cache to hit.
const ACK_BEATS = ["Sure.", "Of course.", "Right.", "Okay.", "Right then.", "Got it."];

// ---------------------------------------------------------------------------
// UNIVERSAL RULE (all campaigns): confirm-on-unclear.
// When Sophie does not fully hear / understand the caller (bad line, noise,
// distortion → low-confidence final transcript), she must ACKNOWLEDGE the miss
// and re-ask instead of silently dropping it and carrying on. These lines are
// pre-canned so they go straight to TTS (no LLM call) — latency-neutral.
// Phrasing varies across consecutive misses; after a few in a row we escalate
// to a "the line is bad" message. A cooldown stops a continuously noisy line
// from spamming re-prompts.
// ---------------------------------------------------------------------------
const CLARIFY_COOLDOWN_MS = 2500;
const CLARIFY_LINES = [
  "Sorry, I didn't quite catch that — could you say it again?",
  "Apologies, you broke up a little there. Could you repeat that for me?",
  "Sorry, I missed that — would you mind saying it once more?",
];
const BAD_LINE_LINES = [
  "I'm sorry, the line isn't very clear. Could you say that again for me, nice and slowly?",
  "Apologies, I'm having a little trouble hearing you — could you repeat that once more?",
];

// ---------------------------------------------------------------------------
// Fix 2+3: Speculative fast-path for short answers
// ---------------------------------------------------------------------------
// When Deepgram returns a FINAL transcript that matches a known short answer
// (yes/no/yeah/nope etc.), process it IMMEDIATELY without waiting for
// utterance_end_ms (saves 750ms+ on yes/no turns). The utterance buffer is
// flushed and speech_final/UtteranceEnd are skipped for that turn.
const FAST_PATH_RE = /^(yes|no|yeah|yep|yup|nope|nah|sure|okay|ok|right|correct|that's right|that's correct|that's fine|speaking|not interested)\.?$/i;

// Minimum length (chars) and word count for a final STT fragment to be
// treated as a real caller utterance during early phases. Short fragments
// like "Hello?" / "What?" / "Hmm?" that arrive mid-Sophie-speech are usually
// background noise barging the TTS — we still process barge events but skip
// the utterance->engine path so phase state stays put.
const NOISE_MIN_CHARS = 4;
// Short words that are REAL answers and must never be noise-suppressed.
const NOISE_EXEMPT_RE = /^\s*(no|yes|yeah|yep|nope|nah|yup|ye|aye|ok|okay)\s*[.?!]*\s*$/i;
const NOISE_FRAGMENTS_RE =
  /^\s*(hello|hi|what|huh|hmm+|sorry|eh|uh+|um+|pardon)\s*[.?!]*\s*$/i;

// Pronunciation fixes applied at the TTS boundary, so EVERY line (scripted or LLM-generated) is covered.
// The LLM is *told* how to say things but does not always comply; normalizing here is guaranteed.
//   TTS_SPELL_OUT   comma list of all-caps abbreviations to read letter by letter ("GDPR" -> "G, D, P, R").
//                   Case-sensitive + word-boundary, so names and ordinary words are left untouched.
//   TTS_REPLACEMENTS JSON object of {regex: spokenForm}, e.g. {"\\bSmileCo\\b": "Smile Co"}. Use it for brand
//                   names the voice mangles (a hyphenated "Brand-2-Go" can get spelled out letter by letter).
const TTS_SPELL_OUT = (process.env.TTS_SPELL_OUT || "").split(",").map((x) => x.trim()).filter((x) => /^[A-Z0-9]{2,}$/.test(x));
const TTS_ABBREV_RE = TTS_SPELL_OUT.length ? new RegExp(`\\b(${TTS_SPELL_OUT.join("|")})\\b`, "g") : null;
export function spellAbbrevForTTS(s) {
  s = String(s || "");
  return TTS_ABBREV_RE ? s.replace(TTS_ABBREV_RE, (m) => m.split("").join(", ")) : s;
}

const TTS_REPLACEMENTS = (() => {
  try {
    return Object.entries(JSON.parse(process.env.TTS_REPLACEMENTS || "{}")).map(([re, to]) => [new RegExp(re, "gi"), to]);
  } catch (e) {
    console.warn("[Pipeline] TTS_REPLACEMENTS is not valid JSON - ignored");
    return [];
  }
})();
export function normalizeBrandForTTS(s) {
  let out = String(s || "");
  for (const [re, to] of TTS_REPLACEMENTS) out = out.replace(re, to);
  return out;
}

import { findAnswer, learnFromConversation } from "./faq-cache.js";

const OPENROUTER_URL = "https://openrouter.ai/api/v1/chat/completions";
const OPENROUTER_REFERER = process.env.OPENROUTER_REFERER || "https://github.com/sophie-voice-agent";
const OPENROUTER_TITLE = process.env.OPENROUTER_TITLE || "Sophie voice agent";

// Anthropic direct API — used by the Sophie V2 engine bridge. Direct API
// gives us native tool calling + streaming; OpenRouter was dropping the
// `tools` parameter which blocked state-machine advancement.
const ANTHROPIC_URL = "https://api.anthropic.com/v1/messages";
const ANTHROPIC_VERSION = "2023-06-01";
// Initial model: Haiku 4.5 (cheap + fast for greeting/security/early phases).
// After SOPHIE_MODEL_SWAP_MS elapsed since session start, we switch to
// Sonnet 4.5 for the rest of the call. Sonnet adheres far better to the
// long, deeply-nested scripted prompts (multi-step data capture and
// compliance wording), where Haiku tends to summarise/skip.
// Cost: ~5× per token but only on the back half of the call → typical
// total cost increase ≈ 60-80% per completed call. Reliability gain is
// the trade.
const ANTHROPIC_MODEL_FAST =
  process.env.ANTHROPIC_MODEL_FAST || "claude-haiku-4-5-20251001";
const ANTHROPIC_MODEL_RELIABLE =
  process.env.ANTHROPIC_MODEL_RELIABLE || "claude-sonnet-4-5-20250929";
const SOPHIE_MODEL_SWAP_MS = Number(process.env.SOPHIE_MODEL_SWAP_MS || 60000);
// Backwards-compat: if the legacy ANTHROPIC_MODEL env is set explicitly,
// use it as a hard override and disable the swap (no two-stage behaviour).
const ANTHROPIC_MODEL_OVERRIDE = process.env.ANTHROPIC_MODEL || null;

// Per-model sampling params for the Anthropic direct path.
// Sonnet 5 / Opus 4.7+ / Fable reject `temperature` outright (400
// invalid_request_error: "`temperature` is deprecated for this model") — the
// Jul 2 Sonnet 5 flip made every freestyle turn fail into the "bear with me"
// fallback. Those models also run adaptive thinking when `thinking` is
// omitted, which is wrong for real-time voice (slower first token + thinking
// eats the 300-token cap) — pin it off where the API accepts that.
// Older models (Haiku / Sonnet 4.5) keep temperature and no thinking field,
// so their request bodies stay byte-identical (prompt-cache safe).
// ponytail: model-family regex; extend when a new family rejects temperature
// (the 400 body names the param).
export function anthropicSamplingParams(model = "") {
  if (!/claude-(sonnet-5|opus-4-[789]|fable|mythos)/.test(model)) return { temperature: 0.4 };
  // Fable/Mythos 400 on an explicit thinking:disabled — omit the field there.
  return /fable|mythos/.test(model) ? {} : { thinking: { type: "disabled" } };
}

// Convert OpenAI-style TOOL_DEFINITIONS to Anthropic's tool schema shape
// (uses `input_schema` instead of `parameters`, no `type: "function"` wrapper).
const ANTHROPIC_TOOLS = TOOL_DEFINITIONS.map((t) => ({
  name: t.name,
  description: t.description,
  input_schema: t.parameters,
}));

// ---------------------------------------------------------------------------
// Groq adapter — Llama 3.3 70B for the "talking" tier
// ---------------------------------------------------------------------------
// SOPHIE_FAST_PROVIDER controls the conversational tier:
//   "groq"      -> Groq Llama 3.3 70B for all phases NOT in PHASE_TOOL_FORCE
//   "anthropic" -> legacy Haiku/Sonnet 90s-swap (default off-switch)
//
// Phases in PHASE_TOOL_FORCE (data capture: name/postcode/address/phone/
// email/dob/financial/consent/sms) ALWAYS use Sonnet, regardless of
// SOPHIE_FAST_PROVIDER, because Llama's tool-calling is less disciplined
// on multi-step compliance scripts.
const GROQ_API_URL = "https://api.groq.com/openai/v1/chat/completions";
const GROQ_MODEL = process.env.GROQ_MODEL || "llama-3.3-70b-versatile";
const SOPHIE_FAST_PROVIDER = (process.env.SOPHIE_FAST_PROVIDER || "anthropic").toLowerCase();

// OpenAI-shape tool definitions for Groq.
const GROQ_TOOLS = TOOL_DEFINITIONS.map((t) => ({
  type: "function",
  function: {
    name: t.name,
    description: t.description,
    parameters: t.parameters,
  },
}));

// ---------------------------------------------------------------------------
// GLM via OpenRouter — Anthropic-compatible endpoint
// ---------------------------------------------------------------------------
// OpenRouter exposes an Anthropic Messages-API-compatible endpoint, so we reuse
// the exact body shape + SSE parser in _anthropicStream below — only the URL,
// auth key, model, and a reasoning toggle differ. Selected per-call via
// engineConfig.llmProvider === "glm-openrouter"; default stays Anthropic direct
// (Haiku/Sonnet swap). The user toggles this live from the dialler to A/B the
// two brains on real calls.
//
// CAUTION: the legacy OpenRouter attempt (OpenAI chat-completions endpoint, see
// note at top of file) dropped the `tools` param, which broke state-machine
// advancement. THIS endpoint is the Anthropic-compatible one and should preserve
// tool_use — but verify booking/SMS/consent tools actually fire under GLM before
// trusting it on live lead calls.
const OPENROUTER_MESSAGES_URL = "https://openrouter.ai/api/v1/messages";
const GLM_MODEL = process.env.GLM_MODEL || "z-ai/glm-5.2";

// Per-phase tool control, used when a state-machine engine is attached (see lib/agent-adapter.js).
// PHASE_TOOLS: only send these tools while in a phase (cuts tokens, stops wrong-tool calls).
//   e.g. { collect_details: ["save_caller_details"], close: ["end_call"] }
// PHASE_TOOL_FORCE: force tool_choice on a phase's first LLM turn(s) - small models tend to answer in
//   prose instead of calling the tool, which leaves a state machine stuck. A string forces iteration 0;
//   an array forces iterations 0, 1, ... in sequence. Prompt-only mode (the default) uses neither.
const PHASE_TOOLS = {};
const PHASE_TOOL_FORCE = {};

const INBOUND_GREETING = process.env.AGENT_GREETING || "Hi there, you're through to Sophie. How can I help?";

const ELEVENLABS_WS_BASE = "wss://api.elevenlabs.io/v1/text-to-speech";
const OPENAI_TTS_URL = "https://api.openai.com/v1/audio/speech";

// Sentence-ending punctuation for streaming TTS
// - Ignore ellipses (period preceded or followed by another period) so that
//   confirmation read-backs like "J... O... H... N..." aren't fragmented per letter
// - MIN_CHUNK_CHARS avoids firing TTS for short fragments like "A." or "5."
//   which cause per-letter TTS calls, jitter-buffer underruns, and tonal/breakup artifacts.
const SENTENCE_END_RE = /(?<!\.)[.?!](?!\.)\s*$/;
const MIN_CHUNK_CHARS = 18;

// STT stall watchdog — see _armSttStall.
const STT_STALL_MS = 1500;
const STT_STALL_FALLBACK_MS = 1200;

// What the caller heard before a live kill: Deepgram Aura ≈ 14 chars/s of
// text, minus ~400ms first-byte latency, snapped DOWN to a sentence boundary so
// a half-heard sentence is repeated rather than skipped (compliance wording).
const TTS_CHARS_PER_SEC = 14;
const TTS_FIRST_BYTE_MS = 400;
export function estimateSpokenPrefix(text, playedMs) {
  const t = String(text || "");
  const chars = Math.floor(Math.max(0, (playedMs || 0) - TTS_FIRST_BYTE_MS) / 1000 * TTS_CHARS_PER_SEC);
  if (chars >= t.length) return t;
  const m = t.slice(0, chars).match(/^[\s\S]*[.?!](?=\s|$)/);
  return m ? m[0].trim() : "";
}

// Reconnection settings for Deepgram
const DG_RECONNECT_DELAY_MS = 1000;
const DG_MAX_RECONNECT_ATTEMPTS = 5;

// ---------------------------------------------------------------------------
// PipelineSession
// ---------------------------------------------------------------------------
export class PipelineSession {
  constructor({
    deepgramApiKey,
    openrouterApiKey,
    elevenlabsApiKey,
    openaiApiKey = "",
    ttsProvider = "deepgram", // "deepgram" | "openai" | "elevenlabs" | "cartesia"
    systemPrompt = "",
    voice = "aura-athena-en", // Deepgram voice (default) or ElevenLabs voice ID when provider=elevenlabs
    openaiTtsVoice = "nova", // OpenAI TTS voice
    elevenlabsVoiceId = "Xb7hH8MSUJpSbSDYk0k2", // ElevenLabs: Alice (British female, verified)
    elevenlabsModelId = "eleven_multilingual_v2", // Higher quality than turbo — cleaner speech
    cartesiaApiKey = "",
    cartesiaVoiceId = "a01c369f-6d2d-4185-bc20-b32c225eab70", // Cartesia: British Customer Support Lady (British female)
    cartesiaModel = "sonic-2", // Cartesia Sonic — fast + natural; accent comes from the voiceId
    cartesiaSpeed = "slowest", // "slowest"|"slow"|"normal"|"fast"|"fastest" — Cartesia's real pace knob
    deepgramSpeed = "", // Deepgram /v1/speak &speed= (Aura-2 voices ONLY; lower=slower; "" = off)
    elevenlabsSpeed = "", // ElevenLabs voice_settings.speed (0.7-1.2; "" = normal)
    inworldApiKey = "",
    inworldVoiceId = "Olivia", // Inworld: British female (Olivia/Eleanor/Sophie/Wendy)
    inworldModel = "inworld-tts-1", // inworld-tts-1 (fast) | inworld-tts-1-max (best quality)
    temperature = 0.7,
    model = "meta-llama/llama-3.3-70b-instruct",
    llmProvider = "anthropic", // "anthropic" (Haiku/Sonnet direct) | "glm-openrouter" (GLM 5.2 via OpenRouter)
    glmModel = "", // OpenRouter model slug when llmProvider=glm-openrouter ("" → GLM_MODEL default)
    tools = [],
    audioEncoding = "mulaw",   // "mulaw" = Twilio 8k (default) | "linear16" = FreeSWITCH
    audioSampleRate = 8000,    // STT INPUT rate (mic). FreeSWITCH = 16000.
    audioOutSampleRate = null, // TTS OUTPUT rate. FreeSWITCH = 8000 (bidirectional fork is 8k). Defaults to input rate.
    onAudio = () => {},
    onTranscript = () => {},
    onToolCall = () => {},
    onInterrupt = () => {},
    onError = () => {},
  }) {
    // Config
    this._dgKey = deepgramApiKey;
    this._orKey = openrouterApiKey;
    this._elKey = elevenlabsApiKey;
    this._openaiKey = openaiApiKey;
    this._ttsProvider = ttsProvider;
    this._openaiTtsVoice = openaiTtsVoice;
    this._elevenlabsVoiceId = elevenlabsVoiceId;
    this._elevenlabsModelId = elevenlabsModelId;
    this._cartesiaKey = cartesiaApiKey;
    this._cartesiaVoiceId = cartesiaVoiceId;
    this._cartesiaModel = cartesiaModel;
    this._cartesiaSpeed = cartesiaSpeed;
    this._deepgramSpeed = deepgramSpeed;
    this._elevenlabsSpeed = elevenlabsSpeed;
    this._inworldKey = inworldApiKey;
    this._inworldVoiceId = inworldVoiceId;
    this._inworldModel = inworldModel;
    this._llmProvider = llmProvider;
    this._glmModel = glmModel;
    this._systemPrompt = systemPrompt;
    this._voice = voice;
    this._temperature = temperature;
    this._model = model;
    this._tools = tools;
    this._audioEncoding = audioEncoding;
    this._audioSampleRate = audioSampleRate;             // STT input rate
    this._audioOutSampleRate = audioOutSampleRate || audioSampleRate; // TTS output rate

    // Callbacks. Wrap _onAudio to time the TRUE first-audio-out per turn (the
    // 152ms "first-speech" log measures sentence-QUEUED; this measures the first
    // audio FRAME reaching the caller, so the gap = TTS first-byte latency).
    this._onAudioRaw = onAudio;
    this._onAudio = (frame) => {
      if (this._respStartedAt && !this._firstAudioLogged) {
        this._firstAudioLogged = true;
        console.log(`[Pipeline] ⏱ utterance→first-AUDIO-out: ${Date.now() - this._respStartedAt}ms`);
      }
      if (ECHO_DIAG) this._diagCaptureSent(frame);
      return this._onAudioRaw(frame);
    };
    this._onTranscript = onTranscript;
    this._onToolCall = onToolCall;
    this._onInterrupt = onInterrupt;
    this._onError = onError;

    // Conversation state
    this._history = [];
    this._context = null;
    this._started = false;
    this._closed = false;

    // Deepgram state
    this._dgWs = null;
    this._dgReconnectAttempts = 0;
    this._dgReconnecting = false;
    this._utteranceBuffer = "";

    // LLM state
    this._llmAbortController = null;

    // TTS state
    this._ttsWs = null;
    this._ttsPlaying = false;
    this._ttsPending = [];
    this._ttsQueue = [];
    this._ttsProcessing = false;

    // Confirm-on-unclear state: cooldown timestamp + consecutive-miss streak
    // (streak escalates phrasing and resets on the next clearly-heard turn).
    this._lastClarifyAt = 0;
    this._clarifyStreak = 0;

    // Start of the current continuous speaking RUN (spans every sentence in a
    // turn). The barge cooldown is measured from here, NOT per-sentence, so the
    // caller can cut in mid-turn instead of hitting a fresh dead-window on each
    // short sentence. null when Sophie is not speaking.
    this._speechRunStartedAt = null;

    // Instant-acknowledgment state: when the caller last barged, and beat rotation.
    this._lastBargeAt = 0;
    this._lastAckBeat = null;
    this._ackCount = 0;

    // Self-echo + caller-echo guard: rolling buffer of recent spoken text
    // from BOTH sides. On poor PSTN paths (long-haul trunks, VoLTE), audio is
    // reflected back 1-2s later. STT picks it up → triggers ghost barges →
    // chops Sophie mid-word. We drop STT transcripts that fuzzy-match
    // anything spoken in the last ECHO_WINDOW_MS.
    this._echoBuffer = []; // [{text, at}]

    // Echo DIAGNOSTIC ring state (only populated when ECHO_DIAG=1). Flat arrays
    // of recent DECIMATED (4kHz) L16 samples — Sophie-out and caller-in — plus a
    // rolling history of measurements for a stability verdict. See ECHO_DIAG.
    this._diagSent = [];          // decimated Int16 of Sophie's TTS (newest last)
    this._diagIn = [];            // decimated Int16 of caller inbound (newest last)
    this._diagLastMeasureAt = 0;
    this._diagHist = [];          // [{corr, lagMs, inRms}]
    this._diagCount = 0;
    this._diagWarned = false;

    // Tool call state
    this._pendingToolCalls = new Map();

    // Email buffering state — wait for domain part before processing
    this._emailBuffer = null;
    this._emailBufferTimeout = null;

    // Fast-path: skip utterance_end wait for short known answers
    this._fastPathFired = false;

    // Pre-cached TTS audio — deterministic lines generated once at start,
    // sent instantly without Deepgram round-trip (saves 200-400ms per turn).
    this._ttsCache = new Map();

    // DNC state — two-step: ask reason, then remove
    this._dncPending = false;

    // Patience/wait state — when caller asks to wait, suppress LLM for a period
    this._waitMode = false;
    this._waitTimer = null;
    this._waitDurationMs = 45000; // 45 seconds of patience

    // Sophie Engine V2 — default to no-op shim, upgraded via setEngineContext()
    // after Twilio "start" event provides direction/isCallback/firstName.
    this._engine = createSophieHandler({
      direction: "unknown",
      isCallback: false,
      firstName: null,
      toolRouter: {},
    });
  }

  /**
   * Attach Sophie V2 engine with call-specific context. Must be called BEFORE
   * start() if V2 is desired. If SOPHIE_ENGINE_V2 env is not "true", the
   * adapter returns a no-op shim and legacy behaviour is preserved.
   */
  setEngineContext({ direction, isCallback, firstName, fullName, toolRouter, onPhaseChange, campaignId } = {}) {
    // Keep a reference so the LLM bridge can execute tool_use blocks
    // emitted by Claude during streaming.
    this._toolRouter = toolRouter || {};
    this._engine = createSophieHandler({
      direction: direction || "unknown",
      isCallback: !!isCallback,
      firstName: firstName || null,
      fullName: fullName || firstName || null,
      toolRouter: toolRouter || {},
      onPhaseChange: onPhaseChange || (() => {}),
      // Observer ONLY. The engine already EXECUTES tools via toolRouter inside
      // _engineStreamCompletion (on Anthropic). It calls this with a single
      // {name, args} object, so forwarding to the executing _onToolCall path
      // double-executed AND poked the dead OpenRouter bridge ("[object Object]"
      // log + 401). Just log the tool name here; never execute from the observer.
      onToolCall: (info) => console.log(`[engine] tool: ${info?.name || "?"}`, info?.args ?? ""),
      streamCompletion: this._engineStreamCompletion.bind(this),
      systemPrompt: this._systemPrompt,
      context: this._context,
      campaignId: campaignId || "default",
    });
    if (this._engine.usingV2) {
      console.log(`[Pipeline] Sophie V2 engine attached (direction=${direction}, isCallback=${!!isCallback}, firstName=${firstName || "null"}, campaign=${campaignId || "default"})`);
    }
  }

  // -------------------------------------------------------------------------
  // Public API
  // -------------------------------------------------------------------------

  /** True while the agent is generating or playing audio (used to let a goodbye finish before hanging up). */
  isSpeaking() {
    return !!(this._ttsPlaying || this._ttsProcessing || this._ttsQueue.length > 0 || this._llmAbortController);
  }

  /** Set initial context (e.g. customer name) before start() */
  setContext(text) {
    this._context = text;
  }

  /** Replace the system prompt before start() — used for returning-caller context injection */
  setSystemPrompt(text) {
    if (typeof text === "string" && text.length > 0) {
      this._systemPrompt = text;
    }
  }

  /**
   * Pre-connect Deepgram STT immediately when the WebSocket stream opens,
   * BEFORE the returning-caller DB lookup. This shaves ~500-800ms off the
   * startup because the Deepgram handshake runs in parallel with the lookup.
   */
  preconnectDeepgram() {
    if (!this._dgWs) {
      console.log("[Pipeline] Pre-connecting Deepgram STT");
      this._connectDeepgram();
    }
  }

  /** Begin the session: await Deepgram ready, then trigger greeting */
  async start() {
    if (this._started) return;
    this._started = true;
    this._sessionStartedAt = Date.now();
    this._loggedModelSwap = false;

    // Build system message
    this._history = [];
    if (this._systemPrompt) {
      this._history.push({ role: "system", content: this._systemPrompt });
    }

    console.log("[Pipeline] Starting session");
    // Connect Deepgram if not already pre-connected
    if (!this._dgWs) this._connectDeepgram();

    // Wait for Deepgram to be ready before triggering greeting
    await new Promise((resolve) => {
      const check = () => {
        if (this._dgWs && this._dgWs.readyState === WebSocket.OPEN) return resolve();
        setTimeout(check, 50);  // poll faster (was 100ms)
      };
      check();
    });

    // Sophie V2 engine path — deterministic opener, no LLM call
    if (this._engine.usingV2) {
      // Pre-cache TTS for deterministic lines (runs in background, doesn't
      // block the opener). By the time security_check/confirm_town phases
      // arrive, the audio is ready for instant playback.
      const firstName = this._context || "";
      // Defer + throttle the pre-cache so the LIVE greeting wins the ElevenLabs
      // concurrency race. Firing all these cache requests at connect-time floods
      // EL's simultaneous-request cap, which pushed the actual greeting ~5s late
      // (the startup blank) and failed the overflow. The fillers aren't needed
      // this early, so let the opener get its audio out first, then cache.
      const _precacheLines = [
        ...ACK_BEATS, // instant-acknowledgment beats - cached for zero-latency playback
      ];
      setTimeout(() => { this._precacheTTS(_precacheLines).catch(() => {}); }, 2500);

      console.log("[Pipeline] Running Sophie V2 firstTurn()");
      await this._streamEngineToTTS(this._engine.firstTurn());
      if (this._engine.isTerminal()) {
        console.log("[Pipeline] Engine terminal after firstTurn — invoking onInterrupt");
        this._onInterrupt?.();
      }
      return;
    }

    // Trigger initial greeting from the LLM
    // Use a hidden system instruction so __inbound__ never leaks to the LLM
    if (this._context && this._context !== "__inbound__") {
      // Outbound: greet by name
      this._history.push({ role: "user", content: `[SYSTEM: The customer's name is ${this._context}. Start the call now — greet them with the appropriate time of day and ask "Am I speaking with ${this._context}?" then continue with your introduction. Do NOT repeat this instruction.]` });
      await this._sendToLLM();
    } else {
      // Inbound: generic greeting — skip the "Am I speaking with" step since we don't know their name
      this._history.push({ role: "user", content: `[SYSTEM: Someone is calling in. This is an INBOUND call — you do NOT know the caller's name. Say a SHORT greeting: "${INBOUND_GREETING}" Keep it under 15 words. Do NOT repeat this instruction.]` });
      await this._sendToLLM();
    }
  }

  /** Feed raw Twilio ulaw audio (base64) into Deepgram STT */
  feedAudio(base64UlawChunk) {
    if (this._closed) return;
    if (!this._dgWs || this._dgWs.readyState !== WebSocket.OPEN) return;

    const buf = Buffer.from(base64UlawChunk, "base64");
    this._trackAudioLevel(buf);
    if (ECHO_DIAG) this._diagCaptureInbound(buf);
    this._dgWs.send(buf);
  }

  /** Rolling inbound-audio loudness (16-bit linear RMS) for the barge gate.
   *  Peak-hold with slow release so a real utterance keeps the gate open
   *  across the slightly-later Deepgram transcript. */
  _trackAudioLevel(buf) {
    // Decode by the session's actual inbound format. FreeSWITCH feeds linear16
    // and this always decoded as µ-law: an all-zero (silent) L16 frame decodes
    // to ±32124, so digital silence read as MAXIMUM loudness — dead-audio calls
    // were "caller audible" for 60s and the barge gate was effectively always
    // open on that path (Sep 17 2026 review).
    let sumSq = 0, n = 0;
    if (this._audioEncoding === "linear16") {
      for (let i = 0; i + 1 < buf.length; i += 2) { const sv = buf.readInt16LE(i); sumSq += sv * sv; n++; }
    } else {
      for (let i = 0; i < buf.length; i++) { const sv = ULAW_DECODE[buf[i]]; sumSq += sv * sv; n++; }
    }
    const rms = n ? Math.sqrt(sumSq / n) : 0;
    this._audioLevel = Math.max(rms, (this._audioLevel || 0) * 0.90);
    this._maxRmsSeen = Math.max(this._maxRmsSeen || 0, rms); // dead-audio guard (server.js)
    // Timestamp of the last foreground-loud caller audio, whether or not STT
    // transcribed it — the dead-air watchdog uses it to tell "caller silent"
    // apart from "caller audible but STT is missing it" (one test call:
    // "Are you there?" fired mid-sentence during a 7s STT deaf spell).
    if (rms >= BARGE_RMS_GATE) this._lastVoiceAt = Date.now();
  }

  // ── Echo diagnostic helpers (active only when ECHO_DIAG=1) ─────────────────
  // Decode an L16 (Int16LE) buffer and box-average it down to ECHO_DIAG_RATE.
  // Box-averaging groups of ECHO_DIAG_DECIM samples is a cheap anti-alias.
  _diagDecimateL16(buf) {
    const n = buf.length >> 1;                 // Int16 sample count
    const out = [];
    for (let i = 0; i + ECHO_DIAG_DECIM <= n; i += ECHO_DIAG_DECIM) {
      let s = 0;
      for (let k = 0; k < ECHO_DIAG_DECIM; k++) s += buf.readInt16LE((i + k) << 1);
      out.push(s / ECHO_DIAG_DECIM);
    }
    return out;
  }

  // Capture a frame of Sophie's OUTGOING audio (base64 L16 16k on FreeSWITCH).
  _diagCaptureSent(b64) {
    if (this._audioEncoding !== "linear16") {
      if (!this._diagWarned) {
        this._diagWarned = true;
        console.log("[EchoDiag] inactive: requires AUDIO_BRIDGE=freeswitch (linear16); current encoding=" + this._audioEncoding);
      }
      return;
    }
    let buf; try { buf = Buffer.from(b64, "base64"); } catch { return; }
    const dec = this._diagDecimateL16(buf);
    for (let i = 0; i < dec.length; i++) this._diagSent.push(dec[i]);
    const cap = Math.round((ECHO_DIAG_REF_MS / 1000) * ECHO_DIAG_RATE);
    if (this._diagSent.length > cap) this._diagSent.splice(0, this._diagSent.length - cap);
  }

  // Capture a frame of the caller's INBOUND audio (already-decoded L16 buffer),
  // then run a throttled measurement while Sophie is speaking.
  _diagCaptureInbound(buf) {
    if (this._audioEncoding !== "linear16") return;
    const dec = this._diagDecimateL16(buf);
    for (let i = 0; i < dec.length; i++) this._diagIn.push(dec[i]);
    const winLen = Math.round((ECHO_DIAG_WIN_MS / 1000) * ECHO_DIAG_RATE);
    const cap = winLen * 3;
    if (this._diagIn.length > cap) this._diagIn.splice(0, this._diagIn.length - cap);

    // Echo only exists while Sophie is speaking — measuring otherwise is noise.
    if (!this._ttsPlaying) return;
    const now = Date.now();
    if (now - this._diagLastMeasureAt < ECHO_DIAG_PERIOD_MS) return;
    // Need enough sent history to search the lag range, and a full inbound window.
    const refNeeded = winLen + Math.round((ECHO_DIAG_MAXLAG_MS / 1000) * ECHO_DIAG_RATE);
    if (this._diagSent.length < Math.min(refNeeded, winLen + 200) || this._diagIn.length < winLen) return;
    this._diagLastMeasureAt = now;
    this._runEchoDiag(winLen);
  }

  // Normalised cross-correlation of the most-recent inbound window against the
  // sent-audio history. Reports peak correlation + the lag (decimated samples →
  // ms) where it occurs. The lag is measured back from the newest SENT sample,
  // so it includes our ~160ms send/playout buffer (constant offset) — read the
  // PATTERN across several lines, not one: high+stable corr at small lag ⇒
  // digital loopback; moderate+jittery corr at larger lag ⇒ acoustic echo;
  // near-silent inbound ⇒ no echo at all (hypothesis would be wrong).
  _runEchoDiag(winLen) {
    const ref = this._diagSent;
    const inb = this._diagIn;
    const win = inb.slice(inb.length - winLen);

    // z-stats for the inbound window (computed once).
    let wMean = 0; for (let i = 0; i < winLen; i++) wMean += win[i]; wMean /= winLen;
    let wSS = 0; for (let i = 0; i < winLen; i++) { const d = win[i] - wMean; wSS += d * d; }
    const winRms = Math.sqrt(wSS / winLen);
    const wNorm = Math.sqrt(wSS) || 1e-9;

    // Level of the most-recent matching-length sent slice (for an RMS compare).
    const sTail = ref.slice(ref.length - winLen);
    let tMean = 0; for (let i = 0; i < winLen; i++) tMean += sTail[i]; tMean /= winLen;
    let tSS = 0; for (let i = 0; i < winLen; i++) { const d = sTail[i] - tMean; tSS += d * d; }
    const sentRms = Math.sqrt(tSS / winLen);

    const maxLag = Math.min(
      Math.round((ECHO_DIAG_MAXLAG_MS / 1000) * ECHO_DIAG_RATE),
      ref.length - winLen
    );
    let bestCorr = -2, bestLag = 0;
    for (let d = 0; d <= maxLag; d++) {
      const start = ref.length - winLen - d;      // align win's last sample to ref[len-1-d]
      if (start < 0) break;
      let rMean = 0; for (let i = 0; i < winLen; i++) rMean += ref[start + i]; rMean /= winLen;
      let dot = 0, rSS = 0;
      for (let i = 0; i < winLen; i++) {
        const rv = ref[start + i] - rMean;
        dot += (win[i] - wMean) * rv;
        rSS += rv * rv;
      }
      const corr = dot / (wNorm * (Math.sqrt(rSS) || 1e-9));
      if (corr > bestCorr) { bestCorr = corr; bestLag = d; }
    }
    const lagMs = Math.round((bestLag / ECHO_DIAG_RATE) * 1000);

    let hint;
    if (winRms < 300) hint = "inbound near-SILENT → little/no echo while she speaks";
    else if (bestCorr >= 0.6 && lagMs <= 350) hint = "strong corr @ small lag → DIGITAL-LOOPBACK-like (frame subtraction may work)";
    else if (bestCorr >= 0.35) hint = "moderate corr / larger lag → ACOUSTIC-echo-like (needs adaptive AEC)";
    else hint = "weak corr → inbound not strongly her echo (caller/noise?)";
    console.log(`[EchoDiag] inRMS=${winRms.toFixed(0)} sentRMS=${sentRms.toFixed(0)} peakCorr=${bestCorr.toFixed(2)} lag≈${lagMs}ms(+~160ms buf) → ${hint}`);

    // Rolling verdict from the recent measurements (corr magnitude + lag jitter).
    this._diagHist.push({ corr: bestCorr, lagMs, inRms: winRms });
    if (this._diagHist.length > 12) this._diagHist.shift();
    if (++this._diagCount % ECHO_DIAG_SUMMARY_EVERY === 0) this._diagSummary();
  }

  _diagSummary() {
    const h = this._diagHist.filter(m => m.inRms >= 300); // only frames with real inbound
    if (h.length < 3) { console.log(`[EchoDiag] SUMMARY: inbound mostly silent while speaking (${this._diagHist.length} samples) → echo may NOT be the blocker — re-check hypothesis`); return; }
    const corrs = h.map(m => m.corr).sort((a, b) => a - b);
    const lags = h.map(m => m.lagMs);
    const medCorr = corrs[Math.floor(corrs.length / 2)];
    const lMean = lags.reduce((a, b) => a + b, 0) / lags.length;
    const lStd = Math.sqrt(lags.reduce((a, b) => a + (b - lMean) ** 2, 0) / lags.length);
    let verdict;
    if (medCorr >= 0.6 && lStd <= 60) verdict = "DIGITAL LOOPBACK (high, stable corr) → subtract our sent frame from inbound";
    else if (medCorr >= 0.3) verdict = "ACOUSTIC ECHO (moderate/jittery corr) → adaptive AEC (speexdsp/WebRTC) with her TTS as reference";
    else verdict = "NO STRONG SELF-ECHO → mid-sentence barge blocker is likely elsewhere; re-investigate";
    console.log(`[EchoDiag] ===== VERDICT (n=${h.length}): medCorr=${medCorr.toFixed(2)} lag=${lMean.toFixed(0)}±${lStd.toFixed(0)}ms → ${verdict} =====`);
  }

  /** User started speaking -- interrupt any in-progress TTS/LLM */
  interrupt() {
    if (this._closed) return;
    console.log("[Pipeline] Interrupt requested");
    // Record kills of LIVE speech (not per-turn cleanup when idle): the next
    // reply's bare ack opener is suppressed for a beat after one, so rapid
    // kill->regenerate cycles don't air as "Of course./Right then." fragment
    // spam (one test call — the caller mocked it as "a good AI thing").
    if (this._ttsPlaying) this._lastLiveKillAt = Date.now();
    // Live kill: capture what the caller actually heard (the sentence that was
    // airing, snapped to a boundary) and what was still queued, so the engine
    // can trim its history and resume the unheard part (seen on a live call).
    let cut = null;
    if (this._ttsPlaying && (this._currentSentence || this._ttsQueue.length)) {
      const text = this._currentSentence || "";
      const playedMs = this._ttsStartedAt ? Date.now() - this._ttsStartedAt : 0;
      cut = { text, spokenText: estimateSpokenPrefix(text, playedMs), unspoken: [...this._ttsQueue] };
      this._turnCut = { turn: this._turnSeq || 0, ...cut };
    }
    this._onInterrupt();

    // Abort in-flight LLM request
    if (this._llmAbortController) {
      this._llmAbortController.abort();
      this._llmAbortController = null;
    }

    // Close current TTS WebSocket
    this._closeTTS();

    // Clear any buffered text waiting to be sent to TTS
    this._ttsPending = [];
    this._ttsQueue = [];
    this._ttsProcessing = false;
    this._ttsPlaying = false;
    if (cut) {
      try { this._engine?.noteInterrupted?.(cut); }
      catch (e) { console.error("[Pipeline] noteInterrupted error:", e.message); }
    }
  }

  /** Return the result of a tool call back to the LLM */
  async sendToolResult(callId, result) {
    if (this._closed) return;

    // HARD RULE — Anthropic only, never OpenRouter. In V2 mode the Sophie engine
    // already executes tools via its toolRouter and continues the turn on the
    // Anthropic bridge (_engineStreamCompletion). The legacy path below feeds the
    // result into _sendToLLM(), which is hardwired to OpenRouter (retired/dead key)
    // and 401s — killing the call right after the first tool call. Skip it in V2.
    if (this._engine && this._engine.usingV2) return;

    const toolResultStr =
      typeof result === "string" ? result : JSON.stringify(result);

    // Add tool result to history
    this._history.push({
      role: "tool",
      tool_call_id: callId,
      content: toolResultStr,
    });

    console.log(`[Pipeline] Tool result for ${callId}: ${toolResultStr.slice(0, 100)}`);

    // Continue LLM generation
    await this._sendToLLM();
  }

  /** Clean up all connections */
  close() {
    if (this._closed) return;
    this._closed = true;
    console.log("[Pipeline] Closing session");
    this._clearSttStall();
    // Caller speech still buffered (final fragments with no speech_final yet)
    // when the line drops must reach the stored transcript: one call (
    // Sep 17 2026) said "remove me from your database" and hung up a second
    // later - nothing was recorded, so the post-call DNC scan had nothing to see.
    if (this._utteranceBuffer && this._utteranceBuffer.trim()) {
      const leftover = this._utteranceBuffer.trim();
      this._utteranceBuffer = "";
      console.log(`[Pipeline] Flushing buffered caller speech at close: "${leftover.slice(0, 80)}"`);
      try { this._onTranscript({ role: "user", text: leftover, at: Date.now() }); } catch { /* sink gone */ }
    }

    // Clear wait timer
    if (this._waitTimer) {
      clearTimeout(this._waitTimer);
      this._waitTimer = null;
    }

    // Abort any in-flight LLM request
    if (this._llmAbortController) {
      this._llmAbortController.abort();
      this._llmAbortController = null;
    }

    // Close Deepgram
    if (this._dgWs) {
      try {
        // Send close frame to Deepgram (empty byte signals end of audio)
        if (this._dgWs.readyState === WebSocket.OPEN) {
          this._dgWs.send(new Uint8Array(0));
        }
        this._dgWs.close();
      } catch {
        // Ignore close errors
      }
      this._dgWs = null;
    }

    // Close TTS
    this._closeTTS();
  }

  // -------------------------------------------------------------------------
  // Deepgram STT
  // -------------------------------------------------------------------------

  _connectDeepgram() {
    if (this._closed) return;

    const dgParams = new URLSearchParams(DEEPGRAM_PARAMS);
    dgParams.set("encoding", this._audioEncoding);
    dgParams.set("sample_rate", String(this._audioSampleRate));
    const url = `${DEEPGRAM_WS_URL}?${dgParams.toString()}`;
    console.log(`[Pipeline] Connecting to Deepgram STT (${this._audioEncoding}/${this._audioSampleRate})`);

    const ws = new WebSocket(url, {
      headers: { Authorization: `Token ${this._dgKey}` },
    });

    ws.on("open", () => {
      console.log("[Pipeline] Deepgram connected");
      this._dgReconnectAttempts = 0;
      this._dgReconnecting = false;
    });

    ws.on("message", (data) => {
      try {
        const msg = JSON.parse(data.toString());
        this._handleDeepgramMessage(msg);
      } catch (err) {
        console.error("[Pipeline] Deepgram parse error:", err.message);
      }
    });

    ws.on("close", (code, reason) => {
      console.log(`[Pipeline] Deepgram closed: ${code} ${reason}`);
      if (!this._closed) {
        this._reconnectDeepgram();
      }
    });

    ws.on("error", (err) => {
      console.error("[Pipeline] Deepgram error:", err.message);
      this._onError(err);
    });

    this._dgWs = ws;
  }

  _reconnectDeepgram() {
    if (this._closed || this._dgReconnecting) return;
    if (this._dgReconnectAttempts >= DG_MAX_RECONNECT_ATTEMPTS) {
      console.error("[Pipeline] Deepgram max reconnect attempts reached");
      this._onError(new Error("Deepgram connection lost after max retries"));
      return;
    }

    this._dgReconnecting = true;
    this._dgReconnectAttempts++;
    const delay = DG_RECONNECT_DELAY_MS * this._dgReconnectAttempts;
    console.log(`[Pipeline] Reconnecting Deepgram in ${delay}ms (attempt ${this._dgReconnectAttempts})`);

    setTimeout(() => {
      this._dgReconnecting = false;
      this._connectDeepgram();
    }, delay);
  }

  _handleDeepgramMessage(msg) {
    const type = msg.type;

    if (type === "Results") {
      const alt = msg.channel?.alternatives?.[0];
      if (!alt) return;

      const transcript = alt.transcript?.trim();
      if (!transcript) {
        // Finalize flushed nothing new — release a buffered final fragment if any.
        if (msg.from_finalize) this._finishStallFlush();
        return;
      }

      const confidence = alt.confidence ?? 1.0;
      const isFinal = msg.is_final;
      const speechFinal = msg.speech_final;

      // Confidence filter: drop low-confidence transcripts caused by
      // background noise (TV, music, traffic, other people talking).
      // Only apply to final transcripts — interim results are used for
      // interrupt detection and don't need the same threshold.
      if (isFinal && confidence < STT_CONFIDENCE_THRESHOLD) {
        console.log(`[Pipeline] Low-confidence transcript (${(confidence * 100).toFixed(0)}%): "${transcript}"`);
        // UNIVERSAL RULE (confirm-on-unclear): do NOT silently swallow a missed
        // utterance and carry on. If Sophie is awaiting the caller's answer,
        // acknowledge the miss and re-ask. We still drop the garbled text (never
        // feed it to the engine, so phase state can't advance off a mishearing).
        this._maybeClarify();
        return;
      }

      // Echo guard: drop transcripts that match Sophie's recent TTS or the
      // caller's own recent utterance (PSTN reflects voice back 1-2s later
      // on long-haul trunks, causing ghost barges that chop Sophie mid-word).
      if (this._looksLikeEcho(transcript)) {
        console.log(`[Pipeline] Echo suppressed: "${transcript}"`);
        return;
      }

      // Stall watchdog: (re)armed on every accepted transcript, cleared when
      // Deepgram closes the utterance (speech_final / UtteranceEnd / Finalize).
      if (msg.from_finalize) this._clearSttStall();
      else this._armSttStall(transcript, confidence, isFinal, speechFinal);

      // Interrupt on confirmed transcribed speech (interim or final).
      // Cooldown measured from the START OF THE SPEAKING RUN (whole turn), not
      // per-sentence — otherwise every short sentence reset a fresh 600ms window
      // and silently swallowed the caller's first interruptions ("had to say
      // hold on 5 times"). Word-based gate (Tier-2 #7): require at least one
      // 2+ letter token — blocks false barges from "mm/uh/ah" artifacts. Jun 23:
      // relaxed from a COMPLETE word (\b..\b) to any 2+ letter run, so we fire on
      // Deepgram's FIRST interim partial ("Wh.." of "Where") instead of waiting
      // for a full 2-word phrase — that wait was the "couple of words before she
      // stopped" lag. Safe: self-echo is screened above by the echo guard (her
      // own words are rejected regardless), so firing earlier can't make her
      // barge on herself. Cooldown also tightened 250→150ms.
      const INTERRUPT_COOLDOWN_MS = 150;
      const runStart = this._speechRunStartedAt || this._ttsStartedAt;
      const timeSinceSpeechStart = runStart ? (Date.now() - runStart) : Infinity;
      const hasSpeechToken = /[a-z]{2,}/i.test(transcript);
      const audioLevel = this._audioLevel || 0;
      // Sep 18 2026: _audioLevel decays x0.90 per 20 ms frame, so by the time the
      // STT transcript arrives (300-800 ms after the words) a real "Speaking." /
      // "No." / "Fuck off." read as ~8 and were gated as noise (403x on Sep 17,
      // 174 of them real speech). Foreground-loud speech in the last 1.5 s counts.
      const voiceRecent = !!this._lastVoiceAt && (Date.now() - this._lastVoiceAt) < 1500;
      if (this._ttsPlaying && hasSpeechToken) {
        if (this._engine?.isTerminal?.()) {
          // The goodbye is airing and end_call is waiting for it to drain. A
          // barge here killed the TTS, the drain-wait returned instantly and
          // the line dropped mid-sentence (Sep 15 2026).
          // Nothing said now can change the outcome — let the close line finish.
          console.log(`[Pipeline] Barge SKIP (closing line, call ending): "${transcript}"`);
        } else if (this._isBackchannel(transcript)) {
          // Backchannel / listening cue ("yeah", "okay", "mm-hm", "alright")
          // while she speaks — do NOT chop her mid-sentence. Interrupting +
          // replaying the prompt on these is what produced the verbatim "parrot"
          // loop (same question 2-3x in one call). She keeps talking; if
          // it was actually the answer, it lands when she finishes (idle) or the
          // 5s dead-air watchdog re-asks once.
          //
          // EXCEPT a REPEATED bare greeting (Jul 3): a caller saying "Hello?"
          // twice in the same speaking run isn't listening — they think the
          // line went dead (6 calls lost to talked-over "Hello?" loops that
          // day). Stop and reassure. A single "hello" keeps the Jul 2
          // listening-cue behavior (seen on a live call). Interim+final STT events of
          // the SAME utterance are deduped by the 1200ms window.
          const bare = String(transcript).toLowerCase().replace(/[^a-z]/g, "");
          if (["hey", "hi", "hiya", "hello"].includes(bare)) {
            const now = Date.now();
            if (now - (this._helloLastCountedAt || 0) > 1200) {
              this._helloRunCount = (this._helloRunCount || 0) + 1;
              this._helloLastCountedAt = now;
            }
          }
          if ((this._helloRunCount || 0) >= 2) {
            console.log(`[Pipeline] Barge OK (repeated hello): "${transcript}"`);
            this._lastBargeAt = Date.now();
            this.interrupt();
            const reassure = "Yes, I'm here — can you hear me okay?";
            this._onTranscript({ role: "assistant", text: reassure, at: Date.now() });
            this._sendToTTS(reassure);
          } else {
            console.log(`[Pipeline] Barge SKIP (backchannel): "${transcript}"`);
          }
        } else if (timeSinceSpeechStart <= INTERRUPT_COOLDOWN_MS) {
          // Barge arrived in the leading-edge guard window — log it so these are
          // no longer invisible (they were the unexplained "she didn't stop").
          console.log(`[Pipeline] Barge HELD: t=${Math.round(timeSinceSpeechStart)}ms <= ${INTERRUPT_COOLDOWN_MS}ms "${transcript}"`);
        } else if (this._isRepeatOfAnsweredUtterance(transcript, true)) {
          // Caller re-asking the SAME question Sophie is mid-answer on — they
          // heard silence during the filler→body LLM gap, not a new thought.
          // Killing the answer here is what lost one call (Jul 6): she
          // never heard answer #1, and answer #2 opened with the same gap.
          console.log(`[Pipeline] Barge SKIP (repeat of question being answered): "${transcript}"`);
        } else if (audioLevel >= BARGE_RMS_GATE || voiceRecent) {
          // Energy gate (Jun 16): only a foreground-loud transcribed barge counts.
          console.log(`[Pipeline] Barge OK: audio=${audioLevel.toFixed(0)} voiceRecent=${voiceRecent} t=${Math.round(timeSinceSpeechStart)}ms "${transcript}"`);
          this._lastBargeAt = Date.now();
          this.interrupt();
        } else {
          console.log(`[Pipeline] Barge GATED: audio=${audioLevel.toFixed(0)} < ${BARGE_RMS_GATE} (noise) "${transcript}"`);
        }
      }

      if (isFinal) {
        // Accumulate final transcript fragments
        this._utteranceBuffer += (this._utteranceBuffer ? " " : "") + transcript;
        console.log(`[Pipeline] STT final fragment: "${transcript}" (speech_final: ${speechFinal})`);

        // Fast-path: if the FULL buffer so far is a known short answer,
        // process immediately without waiting for speech_final/UtteranceEnd.
        // This saves 750ms+ of endpointing wait on yes/no turns.
        const bufferSoFar = this._utteranceBuffer.trim();
        if (!this._fastPathFired && FAST_PATH_RE.test(bufferSoFar) && confidence >= 0.75) {
          console.log(`[Pipeline] Fast-path: "${bufferSoFar}" (${(confidence * 100).toFixed(0)}% confidence)`);
          this._clearSttStall();
          this._fastPathFired = true;
          this._pushEcho(bufferSoFar);
          this._processUtterance(bufferSoFar);
          this._utteranceBuffer = "";
          return;
        }

        if (speechFinal || msg.from_finalize) {
          // Full utterance complete -- record on echo buffer then send to LLM
          this._clearSttStall();
          const finalText = this._utteranceBuffer.trim();
          this._fastPathFired = false;
          this._pushEcho(finalText);
          this._processUtterance(finalText);
          this._utteranceBuffer = "";
        }
      }
    } else if (type === "UtteranceEnd") {
      this._clearSttStall();
      // Catch end-of-speech if we have buffered text
      if (this._utteranceBuffer.trim()) {
        console.log("[Pipeline] UtteranceEnd with buffered text");
        this._fastPathFired = false;
        this._processUtterance(this._utteranceBuffer.trim());
        this._utteranceBuffer = "";
      } else {
        this._fastPathFired = false;
      }
    } else if (type === "SpeechStarted") {
      // Do NOT interrupt on raw SpeechStarted — phone-line echo/noise triggers
      // false positives that chop Sophie mid-sentence ("blank in between" bug).
      // Interrupt is instead triggered only when Deepgram returns transcribed
      // words (interim or final) below, which confirms real user speech.
    }
  }

  // ── STT stall watchdog (Sep 16 2026) ─────────────────────────────────────
  // Deepgram closes an utterance on endpointing (375ms silence) or UtteranceEnd
  // (1100ms word gap). On a noisy line neither fires: one caller's rant (
  // Sep 15) ended at 50.8s on the recording, the final arrived at 58.6s — only
  // because she said "Hello?" — and Sophie sat mute for 8s. If the transcript
  // text stops changing for STT_STALL_MS we send Finalize (Deepgram flushes and
  // replies with from_finalize:true); if even that brings nothing back within
  // STT_STALL_FALLBACK_MS, we process what we already hold.
  _armSttStall(transcript, confidence, isFinal, speechFinal) {
    if (this._closed) return;
    if (speechFinal) { this._clearSttStall(); return; }
    if (transcript === this._stallText) return; // same words → clock keeps running
    this._stallText = transcript;
    // A final fragment is already in _utteranceBuffer; an interim is not.
    this._stallInterim = isFinal ? null : { text: transcript, conf: confidence };
    clearTimeout(this._sttStallTimer);
    this._sttStallTimer = setTimeout(() => this._onSttStall(), STT_STALL_MS);
  }

  _onSttStall() {
    this._sttStallTimer = null;
    if (this._closed) return;
    const pending = (this._utteranceBuffer + " " + (this._stallInterim?.text || "")).trim();
    if (!pending) return;
    if (this._ttsPlaying) {
      // Her turn is still airing — the barge path owns this; look again shortly.
      this._sttStallTimer = setTimeout(() => this._onSttStall(), STT_STALL_MS);
      return;
    }
    console.log(`[Pipeline] STT stall: no new words for ${STT_STALL_MS}ms — Finalize sent: "${pending.slice(0, 60)}"`);
    try {
      if (this._dgWs && this._dgWs.readyState === WebSocket.OPEN) this._dgWs.send(JSON.stringify({ type: "Finalize" }));
    } catch (e) { console.error("[Pipeline] Finalize send failed:", e.message); }
    clearTimeout(this._sttStallFallbackTimer);
    this._sttStallFallbackTimer = setTimeout(() => {
      this._sttStallFallbackTimer = null;
      if (this._closed) return;
      const interim = this._stallInterim;
      const tail = interim && interim.conf >= STT_CONFIDENCE_THRESHOLD ? interim.text : "";
      const text = (this._utteranceBuffer + " " + tail).trim();
      this._clearSttStall();
      if (!text) return;
      console.log(`[Pipeline] STT stall: Finalize brought nothing back — processing held text: "${text.slice(0, 60)}"`);
      this._utteranceBuffer = "";
      this._fastPathFired = false;
      this._pushEcho(text);
      this._processUtterance(text);
    }, STT_STALL_FALLBACK_MS);
  }

  // Finalize acknowledged with no new words: release a buffered final if any.
  _finishStallFlush() {
    this._clearSttStall();
    const text = this._utteranceBuffer.trim();
    if (!text) return;
    this._utteranceBuffer = "";
    this._fastPathFired = false;
    this._pushEcho(text);
    this._processUtterance(text);
  }

  _clearSttStall() {
    clearTimeout(this._sttStallTimer); this._sttStallTimer = null;
    clearTimeout(this._sttStallFallbackTimer); this._sttStallFallbackTimer = null;
    this._stallText = null;
    this._stallInterim = null;
  }

  // True when the utterance is ONLY a stop/wait signal (a barge to halt Sophie)
  // with no substantive content — e.g. "hold on", "wait", "stop", "yeah hold
  // on". Used to yield instead of advancing the engine. Returns FALSE when the
  // pause word carries a real follow-up ("wait, who is this?") or for plain
  // answers ("yes"/"no") so consent/replies are never swallowed.
  _isPurePause(text) {
    const t = String(text || "").toLowerCase();
    const PAUSE = "(?:wait|hold on|hold up|hang on|one (?:moment|minute|second|sec)|give me a (?:minute|moment|second|sec)|just a (?:sec|second|minute|moment)|bear with(?: me)?|one sec|stop(?: talking)?|pause|shush|be quiet|quiet)";
    if (!new RegExp(`\\b${PAUSE}\\b`).test(t)) return false;
    const residual = t
      .replace(new RegExp(`\\b${PAUSE}\\b`, "g"), " ")
      .replace(/\b(yeah|yes|yep|yup|ok|okay|um+|uh+|er|so|please|just|a|an|the|hey|sorry|now|right|hi|hello|sophie|hmm|mm)\b/g, " ")
      .replace(/[^a-z]+/g, " ")
      .trim();
    return residual.length === 0;
  }

  // True when the utterance is ONLY a short acknowledgment / listening cue
  // ("yeah", "okay", "mm-hm", "alright", "that's fine", "sure okay") with no
  // substantive content. Said WHILE Sophie is still speaking, these are
  // backchannel — they must NOT chop her mid-sentence (barge) NOR be fed to the
  // engine as an answer (deterministic-intro/question phases re-prompt the whole
  // line on a backchannel → the verbatim "parrot" loop heard on one call,
  // same question asked 3x). DECLINES ("no", "not interested", "stop", "wait")
  // and any question word are deliberately excluded so they still interrupt and
  // route normally. Only suppressed while she speaks; when idle and awaiting a
  // reply, a bare "yes"/"okay" is a real answer and passes through untouched.
  _isBackchannel(text) {
    const t = String(text || "")
      .toLowerCase()
      .replace(/['-]/g, "")
      .replace(/[^a-z\s]/g, " ")
      .replace(/\s+/g, " ")
      .trim();
    if (!t) return false;
    // Never treat a decline / stop / question as a backchannel.
    if (/\b(no|nah|nope|not|dont|stop|wait|hold|who|what|why|how|when|where|cancel|remove|busy|later)\b/.test(t)) return false;
    const ACK = new Set([
      "yeah","yea","yep","yup","ya","ye","aye","ok","okay","okey","sure","right",
      "alright","alrighty","fine","cool","gotcha","mm","mmhmm","mhm","mmhm","uhhuh",
      "hmm","yes","good","great","lovely","perfect","brilliant","absolutely",
      "definitely","course","thats","that","is","so","well","then","i","see","of",
      // Bare greetings mid-TTS are listening cues, not replies — a stray "Hey."
      // barged the whole pitch away on one call (Jul 2). When Sophie
      // is idle (sophieBusy=false) a "hello?" still reaches the engine normally.
      "hey","hi","hello","hiya",
    ]);
    const toks = t.split(" ").filter(Boolean);
    if (!toks.length || toks.length > 3) return false; // >3 words = substantive
    return toks.every((w) => ACK.has(w));
  }

  // True when the caller's new speech is (the start of) the same utterance the
  // current assistant turn is answering (_answeringUtterance). partial=true is
  // for interim barge transcripts: prefix match so "You are calling" matches
  // "You are calling from where?" before the phrase completes. Full utterances
  // need >=8 chars and equality/containment, so short answers ("yes") never match.
  // Token overlap catches what containment can't: reworded repeats ("have you
  // been" -> "you've been") and ASR garble of the same question ("operating
  // for" -> "not praying for") — one test call (Jul 7), where five such
  // variants each killed the in-flight answer and only ack openers aired.
  // Jaccard for full utterances; coverage-of-current for interim partials (a
  // partial is a prefix, so most of ITS tokens should appear in the question).
  _isRepeatOfAnsweredUtterance(text, partial = false) {
    const norm = (s) => String(s || "").toLowerCase().replace(/[^a-z0-9\s]/g, "").replace(/\s+/g, " ").trim();
    const prev = norm(this._answeringUtterance);
    const cur = norm(text);
    if (!prev || !cur) return false;
    const pt = new Set(prev.split(" "));
    const ct = new Set(cur.split(" "));
    let inter = 0;
    for (const t of ct) if (pt.has(t)) inter++;
    if (partial) {
      if (cur.length >= 3 && (prev.startsWith(cur) || cur.startsWith(prev))) return true;
      return ct.size >= 3 && inter / ct.size >= 0.7;
    }
    if (cur.length < 8) return false;
    if (prev.includes(cur) || cur.includes(prev)) return true;
    return inter / (pt.size + ct.size - inter) >= 0.55;
  }

  async _processUtterance(text, { replayed = false } = {}) {
    if (!text || this._closed) return;

    // Noise-fragment guard: short ambiguous utterances ("Hello?", "What?",
    // "Hmm?") that arrive mid-Sophie-speech are usually background noise
    // barging the TTS — NOT real user replies. We still log/interrupt as
    // normal, but we DO NOT pass them to the engine, so phase state can't
    // advance off a noise blip. Sophie naturally re-starts her last turn.
    const trimmed = String(text || "").trim();

    // Backchannel guard (see _isBackchannel): a bare acknowledgment uttered while
    // Sophie is still speaking is a listening cue, not a reply. Don't advance the
    // engine off it — that re-prompted the whole line (the "parrot" loop). This
    // also runs BEFORE the unconditional interrupt() below, so she isn't chopped.
    // When she's idle and genuinely awaiting an answer, a bare "yes"/"okay" is a
    // real reply and is NOT caught here (sophieBusy is false).
    const sophieBusy = this._ttsPlaying || this._ttsProcessing || this._ttsQueue.length > 0 || !!this._llmAbortController;
    // A reply shortly after an "Are you there?" prompt is the caller confirming
    // presence — it MUST reach the engine even if it collides with the next
    // prompt's TTS (Jul 6: four eaten "Yes." rounds in a row). The
    // engine then re-asks the pending phase question instead of looping.
    const answeringDeadAir = this._deadAirPromptAt && (Date.now() - this._deadAirPromptAt) < 12000;
    if (sophieBusy && !answeringDeadAir && this._isBackchannel(trimmed)) {
      console.log(`[Pipeline] Backchannel "${trimmed}" while speaking — acknowledged, engine NOT advanced`);
      this._onTranscript({ role: "user", text: trimmed, at: Date.now() });
      // Stash it: if it arrived during the turn's FINAL sentence it's almost
      // certainly the caller answering slightly early, not a listening cue —
      // A caller's "Yep." to the consent question was eaten here (Jul 3), the
      // booking never happened. Replayed at turn end in _processTTSQueue.
      this._pendingAck = { text: trimmed, at: Date.now() };
      return;
    }

    // Repeat-of-question guard (Jul 6): the caller re-asking the
    // SAME thing they just asked means they heard dead air while the answer was
    // being generated — the answer they want is already in flight. Feeding the
    // repeat to the engine would interrupt() that answer and regenerate it,
    // opening the same filler→silence gap again. Log it and let the answer play.
    if (sophieBusy && this._isRepeatOfAnsweredUtterance(trimmed)) {
      console.log(`[Pipeline] Repeat of question being answered — engine NOT advanced, answer plays: "${trimmed}"`);
      this._onTranscript({ role: "user", text: trimmed, at: Date.now() });
      return;
    }

    const isNoise = (trimmed.length < NOISE_MIN_CHARS || NOISE_FRAGMENTS_RE.test(trimmed)) && !NOISE_EXEMPT_RE.test(trimmed);
    if (isNoise) {
      // Only suppress noise when Sophie is actively speaking (TTS queue or LLM
      // in flight). When Sophie is IDLE, let the utterance through so the LLM
      // can re-prompt ("I'm still here — I was just asking..."). This prevents
      // the "Hello?" → dead silence → caller drops failure mode.
      const sophieIdle = !this._ttsProcessing && this._ttsQueue.length === 0 && !this._llmAbortController;
      if (!sophieIdle && !answeringDeadAir) {
        console.log(`[Pipeline] Suppressing noise-fragment utterance: "${trimmed}" (Sophie speaking)`);
        this._onTranscript({ role: "user", text: trimmed, at: Date.now() });
        return;
      }
      console.log(`[Pipeline] Noise-fragment "${trimmed}" but Sophie idle — passing through for re-prompt`);
    }

    // Email buffering: if the utterance looks like a partial email (contains
    // "at" or "@" but no domain suffix), buffer it and wait for the rest.
    const looksLikePartialEmail = /\b(at|@)\s*$/i.test(trimmed) && !/\.(com|co\.uk|org|net|gmail|yahoo|hotmail|outlook)/i.test(trimmed);
    if (looksLikePartialEmail) {
      console.log(`[Pipeline] Buffering partial email: "${trimmed}"`);
      this._emailBuffer = trimmed;
      this._emailBufferTimeout = setTimeout(() => {
        if (this._emailBuffer) {
          console.log(`[Pipeline] Email buffer timeout — processing: "${this._emailBuffer}"`);
          const buffered = this._emailBuffer;
          this._emailBuffer = null;
          this._processUtterance(buffered);
        }
      }, 2500);
      return;
    }
    // If we have a buffered email and this utterance is the domain part, merge them.
    if (this._emailBuffer) {
      clearTimeout(this._emailBufferTimeout);
      const merged = this._emailBuffer + " " + trimmed;
      this._emailBuffer = null;
      console.log(`[Pipeline] Email merged: "${merged}"`);
      text = merged;
    }

    // A clearly-heard utterance got through — reset the consecutive-miss streak
    // so phrasing starts fresh next time the line degrades.
    this._clarifyStreak = 0;
    // Response-latency timer: from the moment we accept the caller's utterance
    // to the first audio sentence sent back (logged once per turn in _sendToTTS).
    this._respStartedAt = Date.now();
    this._respLogged = false;
    this._firstAudioLogged = false;
    console.log(`[Pipeline] User utterance: "${text}"`);
    // A replayed backchannel was already written to the transcript when the
    // guard stashed it — logging it again doubled the caller's turn (Hassan).
    if (!replayed) this._onTranscript({ role: "user", text, at: Date.now() });
    // Remember what this turn is answering, for the repeat-of-question guard.
    this._answeringUtterance = text;
    // A real utterance supersedes any stashed backchannel — never replay a
    // stale ack over the caller's actual reply.
    this._pendingAck = null;
    // Presence confirmed — stop bypassing the backchannel guard.
    this._deadAirPromptAt = null;

    // Call is ending (engine terminal: goodbye airing, end_call waiting for it
    // to drain). Don't kill the goodbye and don't feed the engine — it ignores
    // terminal-phase input anyway (Sep 15 2026).
    if (this._engine?.usingV2 && this._engine.isTerminal?.()) {
      console.log(`[Pipeline] Utterance after the close line — ignored, letting the goodbye finish: "${text}"`);
      return;
    }

    // Cancel any in-progress LLM/TTS from previous turn
    this.interrupt();

    // Give PSTN in-flight audio time to flush to caller's device BEFORE we start
    // new TTS. Trimmed 220→150ms to shave response latency (still enough to avoid
    // the caller's tail-audio overlapping Sophie's first word).
    await new Promise(r => setTimeout(r, 150));

    // Pure-pause / "stop" guard (V2): if the caller's utterance is ONLY a
    // request to halt or wait — they barged in to STOP Sophie, not to reply —
    // do NOT feed it to the engine. The engine would classify it, find no
    // actionable intent, and re-run the phase (resume the pitch) — exactly the
    // "she assumes she can proceed after I stopped her" problem. Instead
    // acknowledge and YIELD: the engine phase is untouched, so she resumes
    // naturally when the caller actually speaks, and the 5s dead-air watchdog
    // checks in if they stay silent.
    if (this._engine?.usingV2 && this._isPurePause(text)) {
      console.log(`[Pipeline] Pure-pause/stop — yielding, engine NOT advanced: "${text}"`);
      const yieldAck = "Sure.";
      this._onTranscript({ role: "assistant", text: yieldAck, at: Date.now() });
      this._sendToTTS(yieldAck);
      await this._processTTSQueue();
      return;
    }

    // Sophie V2 engine path — owns DNC, FAQ, wait, and state transitions.
    // Legacy DNC/wait/FAQ logic below is bypassed because the engine handles
    // all of it via its state machine + built-in FAQ retrieval.
    if (this._engine.usingV2) {
      await this._streamEngineToTTS(this._engine.onCallerUtterance(text));
      if (this._engine.isTerminal()) {
        console.log("[Pipeline] Engine reached terminal phase — invoking onInterrupt");
        this._onInterrupt?.();
      }
      return;
    }

    // Legacy path — track history only when not using V2
    this._history.push({ role: "user", content: text });
    // Detect DNC/opt-out requests — ask for reason first, then remove
    const dncPattern = /\b(don'?t call|stop calling|remove me|take me off|don'?t contact|never call|no more calls|leave me alone|take my number off|delete my number|unsubscribe|opt out|opt-out)\b/i;
    if (dncPattern.test(text) && !this._dncPending) {
      console.log("[Pipeline] DNC request detected — asking for reason first");
      this._dncPending = true;
      const askReason = "Of course, that's absolutely fine. Just before I remove you, could you let me know why? It really helps us improve. Was it the timing, or is it just not something you're interested in?";
      this._history.push({ role: "assistant", content: askReason });
      this._onTranscript({ role: "assistant", text: askReason, at: Date.now() });
      this._sendToTTS(askReason);
      await this._processTTSQueue();
      return;
    }

    // If DNC is pending, capture the reason and then remove
    if (this._dncPending) {
      console.log("[Pipeline] DNC reason received: " + text);
      this._dncPending = false;
      const reason = text.trim().slice(0, 200);
      const dncCallId = "auto_dnc_" + Date.now();
      this._onToolCall("mark_dnc", { reason: reason }, dncCallId);
      const dncResponse = "Thank you for letting me know. I've removed your number from our list and you won't be contacted again. Sorry to have bothered you, have a lovely day!";
      this._history.push({ role: "assistant", content: dncResponse });
      this._onTranscript({ role: "assistant", text: dncResponse, at: Date.now() });
      this._sendToTTS(dncResponse);
      await this._processTTSQueue();
      return;
    }

    // Detect "wait" requests — enter patience mode
    const waitPattern = /\b(wait|hold on|one moment|one minute|one second|give me a (minute|moment|second|sec)|hang on|bear with|just a sec|just a minute|just a moment|let me (check|look|find|get))\b/i;
    if (waitPattern.test(text)) {
      console.log("[Pipeline] Wait detected — entering patience mode for 45s");
      this._waitMode = true;
      if (this._waitTimer) clearTimeout(this._waitTimer);
      this._waitTimer = setTimeout(() => {
        if (this._waitMode) {
          console.log("[Pipeline] Patience timer expired — prompting caller");
          this._waitMode = false;
          // Gently prompt after waiting
          const prompt = "Take your time. Whenever you're ready, just let me know.";
          this._history.push({ role: "assistant", content: prompt });
          this._onTranscript({ role: "assistant", text: prompt, at: Date.now() });
          this._sendToTTS(prompt);
          this._processTTSQueue();
        }
      }, this._waitDurationMs);

      // Send a brief acknowledgement
      const ack = "Of course, take your time. I'll wait.";
      this._history.push({ role: "assistant", content: ack });
      this._onTranscript({ role: "assistant", text: ack, at: Date.now() });
      this._sendToTTS(ack);
      await this._processTTSQueue();
      return;
    }

    // If in wait mode and caller says something short/non-substantive, stay quiet
    if (this._waitMode) {
      const shortResponse = text.trim().split(/\s+/).length <= 3;
      const filler = /^(yeah|yes|ok|okay|sure|right|mm|hmm|uh|um|perfect|great|fine|alright|yep|no|nah)$/i.test(text.trim());
      if (shortResponse || filler) {
        console.log("[Pipeline] In wait mode — ignoring short/filler utterance");
        return;
      }
      // Substantive response — exit wait mode
      console.log("[Pipeline] Exiting wait mode — substantive response received");
      this._waitMode = false;
      if (this._waitTimer) {
        clearTimeout(this._waitTimer);
        this._waitTimer = null;
      }
    }

    // Check FAQ cache first — instant response if matched
    const faq = findAnswer(text);
    if (faq.matched) {
      console.log(`[Pipeline] FAQ cache hit: "${faq.question}"`);
      this._history.push({ role: "assistant", content: faq.answer });
      this._onTranscript({ role: "assistant", text: faq.answer, at: Date.now() });
      this._sendToTTS(faq.answer);
      await this._processTTSQueue();
      return;
    }

    await this._sendToLLM();

    // Auto-learning disabled — was caching conversation-specific exchanges as universal FAQs
    // FAQs should only be added manually via /api/faqs or the hardcoded list
  }

  // -------------------------------------------------------------------------
  // Sophie V2: engine → Anthropic direct API bridge (DI) and TTS streamer
  // -------------------------------------------------------------------------
  //
  // Uses Anthropic's native Messages API with tool calling. When Claude emits
  // a tool_use block, we execute it via this._toolRouter, append the result
  // to the conversation, and loop until Claude produces a terminal (text-only)
  // turn. Tool executions also feed back through this._engine.onToolResult()
  // so the state machine can advance (e.g. save_lead_details success → fire
  // the name_and_postcode_captured intent).

  async *_engineStreamCompletion({ system, messages, phase = null }) {
    const controller = new AbortController();
    this._llmAbortController = controller;

    // Convert engine history (plain {role, content} with string content) into
    // Anthropic messages format. The first turn may arrive with no prior user
    // message; the engine itself already seeds a synthetic "(silence)" user
    // turn when that's the case.
    const convo = messages.map((m) => ({
      role: m.role === "assistant" ? "assistant" : "user",
      content: typeof m.content === "string" ? m.content : String(m.content ?? ""),
    }));

    // Phase-specific forced tool(s). Supports string (single) or array (chain).
    // GUARD: skip forced tools when the engine has turnsInPhase === 0 — the
    // deterministic opener should handle that turn, not the LLM+forced tool.
    // This is a safety net: deterministic+prompt phases emit their opener in
    // the engine at turnsInPhase=0 and return before reaching _streamLLM.
    // If we somehow reach here at turnsInPhase=0, forcing tools would pre-fill
    // from context (Bug 1). Skip the force and let the LLM run free.
    const turnsInPhase = this._engine?.machine?.turnsInPhase ?? -1;
    const rawForce = phase && PHASE_TOOL_FORCE[phase] ? PHASE_TOOL_FORCE[phase] : null;
    // Skip forced tools at turnsInPhase=0 to prevent pre-fill from context
    // (Bug 1) — UNLESS the caller already gave data in a prior phase (e.g.
    // "postcode" mentioned in conversation history). In that case, the
    // deterministic source returned null intentionally and we WANT the LLM
    // to extract from history immediately.
    const lastUtterance = (this._engine?.lastUtterance || "").toLowerCase();
    const callerAlreadyGaveData = lastUtterance.includes("postcode") || lastUtterance.includes("post code")
      // callback_capture entered with the time already known ("call me Monday at
      // 4PM" said while busy): book it on turn 0 instead of asking again.
      || (phase === "callback_capture" && !!this._engine?.machine?.state?.callback_time_hint);
    const skipForce = rawForce && turnsInPhase === 0 && !callerAlreadyGaveData;
    if (skipForce) {
      console.log(`[Pipeline V2] Skipping forced tool for ${phase} — turnsInPhase=0 (deterministic should handle)`);
    }
    const forcedTools = rawForce && !skipForce
      ? (Array.isArray(rawForce) ? rawForce : [rawForce])
      : [];

    try {
    // Tool-use loop. Max 6 iterations so chained forced tools + final reply fit.
    for (let iter = 0; iter < 6; iter++) {
      // Force tool_choice for iter 0..N matching the forcedTools array.
      // Claude must be free to produce a text reply (otherwise it would loop
      // calling the same tool forever).
      const toolChoice = iter < forcedTools.length && forcedTools[iter]
        ? { type: "tool", name: forcedTools[iter] }
        : null;

      const { text, toolUses, stopReason } = yield* this._anthropicStream({
        system,
        messages: convo,
        controller,
        toolChoice,
        phase,
      });

      // If no tools were called, we're done.
      if (stopReason !== "tool_use" || toolUses.length === 0) {
        return;
      }

      // Record the assistant turn (with tool_use blocks) before sending
      // tool_result back — Anthropic requires paired assistant/tool_result.
      const assistantContent = [];
      if (text) assistantContent.push({ type: "text", text });
      for (const tu of toolUses) {
        assistantContent.push({
          type: "tool_use",
          id: tu.id,
          name: tu.name,
          input: tu.input,
        });
      }
      convo.push({ role: "assistant", content: assistantContent });

      // Execute each tool and collect results.
      const toolResults = [];
      for (const tu of toolUses) {
        let result;
        try {
          const impl = this._toolRouter?.[tu.name];
          if (!impl) {
            result = { ok: false, error: `Tool ${tu.name} not available` };
          } else {
            // 5s timeout on tool execution — prevents call freeze if
            // external API (Ideal Postcodes) hangs.
            const toolTimeout = new Promise((_, reject) =>
              setTimeout(() => reject(new Error(`Tool ${tu.name} timed out after 5s`)), 5000)
            );
            result = await Promise.race([impl(tu.input || {}), toolTimeout]);
            if (result === null || result === undefined) result = { ok: true };
          }
        } catch (err) {
          console.error(`[Pipeline V2] Tool ${tu.name} error:`, err.message);
          result = { ok: false, error: err.message };
        }

        // Let the engine's state machine react to the tool result.
        try { this._engine.onToolResult?.(tu.name, result); } catch {}

        toolResults.push({
          type: "tool_result",
          tool_use_id: tu.id,
          content: JSON.stringify(result).slice(0, 2000),
        });
      }
      convo.push({ role: "user", content: toolResults });

      // Check if tools advanced the engine to a new phase with a deterministic
      // opener. Only check AFTER all forced tools have completed — don't cut
      // the chain short (e.g. save_lead_details → lookup_address must both run
      // before we emit confirm_town's deterministic template).
      const allForcedDone = iter >= forcedTools.length - 1;
      if (allForcedDone) {
      try {
        const newPhase = this._engine?.machine?.phase;
        if (newPhase && newPhase !== phase) {
          console.log(`[Pipeline V2] Phase changed mid-loop: ${phase} → ${newPhase}`);
          // If a tool advanced us INTO a terminal phase (e.g. schedule_callback
          // → end_callback_booked), run that phase's proper close sequence: speak
          // the closeKey goodbye line, then call end_call (whose wrapper already
          // waits for the TTS to drain before hanging up). Previously terminal
          // phases had no deterministic opener, so the LLM ad-libbed half a line
          // ("Alright, Sam.") that the hangup then cut off — the "she hung up
          // without closing" bug.
          if (this._engine.isTerminal?.()) {
            console.log(`[Pipeline V2] ${newPhase} is terminal — speaking close line, then end_call`);
            yield* this._engine._runPhase(newPhase);
            return;
          }
          const deterministicLine = this._engine._getDeterministicForPhase?.(newPhase);
          if (deterministicLine) {
            console.log(`[Pipeline V2] Emitting deterministic opener for ${newPhase}: "${deterministicLine.slice(0, 60)}..."`);
            yield deterministicLine;
            if (this._engine.history) this._engine.history.push({ role: "assistant", content: deterministicLine });
            return;
          }
          // No deterministic opener — rebuild system prompt for the new phase
          // so the LLM generates a response with the correct phase context.
          const newSystem = this._engine._buildSystemForPhase?.(newPhase);
          if (newSystem) {
            system = newSystem;
            phase = newPhase;
            console.log(`[Pipeline V2] Rebuilt system prompt for ${newPhase} — LLM continues with correct context`);
          } else {
            console.log(`[Pipeline V2] No deterministic opener for ${newPhase} — LLM continues with stale prompt`);
          }
        }
      } catch (err) {
        console.error(`[Pipeline V2] Mid-loop phase check error:`, err.message);
      }
      } // end allForcedDone check
      // Continue loop — Claude will now produce the user-facing reply.
    }
    } finally {
      if (this._llmAbortController === controller) this._llmAbortController = null;
    }
  }

  /**
   * One round-trip to Anthropic. Streams text deltas to the caller as they
   * arrive, accumulates tool_use blocks silently, and returns metadata when
   * the response completes.
   */
  async *_anthropicStream({ system, messages, controller, toolChoice = null, phase = null }) {
    // Phase-based provider routing:
    //   - PHASE_TOOL_FORCE phase  -> Sonnet 4.5 (reliable tool calls)
    //   - any other phase + SOPHIE_FAST_PROVIDER=groq -> Groq Llama 3.3 70B
    //   - otherwise legacy Haiku/Sonnet 90s-swap path
    const isToolPhase = !!(phase && PHASE_TOOL_FORCE[phase]);
    if (!isToolPhase && SOPHIE_FAST_PROVIDER === "groq" && process.env.GROQ_API_KEY) {
      const result = yield* this._groqStream({ system, messages, controller, toolChoice, phase });
      return result;
    }

    // Provider routing: GLM via OpenRouter (Anthropic-compatible) vs Anthropic direct.
    const useGlm = this._llmProvider === "glm-openrouter";
    const key = useGlm ? process.env.OPENROUTER_API_KEY : process.env.ANTHROPIC_API_KEY;
    if (!key) throw new Error(`${useGlm ? "OPENROUTER_API_KEY" : "ANTHROPIC_API_KEY"} not set`);

    // Pick model: GLM short-circuit > hard override > tool-phase pin to Sonnet > 90s-swap > Haiku default.
    let model;
    if (useGlm) {
      model = this._glmModel || GLM_MODEL;
      if (!this._loggedGlm) {
        console.log(`[Pipeline V2] LLM provider: GLM via OpenRouter → ${model}`);
        this._loggedGlm = true;
      }
    } else if (ANTHROPIC_MODEL_OVERRIDE) {
      model = ANTHROPIC_MODEL_OVERRIDE;
      if (!this._loggedOverride) {
        console.log(`[Pipeline V2] LLM model (ANTHROPIC_MODEL override): ${model}`);
        this._loggedOverride = true;
      }
    } else if (isToolPhase && SOPHIE_FAST_PROVIDER === "groq") {
      // When Groq is the fast tier, pin tool-phases to Sonnet for reliability.
      model = ANTHROPIC_MODEL_RELIABLE;
      if (!this._loggedSonnetPin) {
        console.log(`[Pipeline V2] Tool-phase ${phase} → ${model} (Groq talk-tier active)`);
        this._loggedSonnetPin = true;
      }
    } else {
      const elapsed = Date.now() - (this._sessionStartedAt || Date.now());
      model = elapsed >= SOPHIE_MODEL_SWAP_MS
        ? ANTHROPIC_MODEL_RELIABLE
        : ANTHROPIC_MODEL_FAST;
      // Log model swap event exactly once per call.
      if (model === ANTHROPIC_MODEL_RELIABLE && !this._loggedModelSwap) {
        console.log(`[Pipeline V2] Model swap → ${model} after ${Math.round(elapsed / 1000)}s`);
        this._loggedModelSwap = true;
      }
    }
    // Prompt caching: wrap system prompt as array with cache_control on the
    // last block. Anthropic charges full price on the first turn, then 90%
    // discount on cache hits for subsequent turns. With a ~3.3K token system
    // prompt and 15 turns per call, this saves ~80% of input token cost.
    // Prompt caching: the engine marks the stable/volatile boundary with
    // CACHE_BREAK (persona+rules+preferred before it; phase/FAQ/state after).
    // Put the cache_control breakpoint on the STABLE prefix so it's re-read at
    // ~10% cost on later turns instead of re-processed in full every turn.
    // GLM/OpenRouter doesn't support Anthropic caching — send a plain string.
    const brk = typeof system === "string" ? system.indexOf(CACHE_BREAK) : -1;
    const stableText = brk >= 0 ? system.slice(0, brk) : system;
    const volatileText = brk >= 0 ? system.slice(brk + CACHE_BREAK.length) : "";
    let systemBlocks;
    if (useGlm) {
      systemBlocks = brk >= 0 ? `${stableText}\n\n---\n\n${volatileText}` : system;
    } else {
      systemBlocks = [{ type: "text", text: stableText, cache_control: { type: "ephemeral" } }];
      if (volatileText) systemBlocks.push({ type: "text", text: volatileText });
    }
    // Phase-specific tool filtering — only send relevant tools to reduce token cost
    const phaseTools = phase && PHASE_TOOLS[phase] !== undefined
      ? ANTHROPIC_TOOLS.filter(t => PHASE_TOOLS[phase].includes(t.name))
      : ANTHROPIC_TOOLS;

    const body = {
      model,
      system: systemBlocks,
      messages,
      max_tokens: 300,
      stream: true,
      // GLM (OpenAI-compat via OpenRouter) accepts temperature; Anthropic
      // models get per-family params (Sonnet 5+ rejects temperature with 400).
      ...(useGlm ? { temperature: 0.4 } : anthropicSamplingParams(model)),
    };
    // GLM 5.2 is a reasoning model — disable its think-before-speaking step so
    // time-to-first-token stays low enough for real-time voice. NOTE: only
    // `thinking:{type:"disabled"}` actually works; OpenRouter's `reasoning.*`
    // params are ignored by GLM (verified: 7.9s→1.6s, tool-calling preserved).
    if (useGlm) body.thinking = { type: "disabled" };
    // Only include tools field if there are tools to send (Anthropic errors on empty array)
    if (phaseTools.length > 0) {
      body.tools = phaseTools;
    }
    if (toolChoice) {
      body.tool_choice = toolChoice;
      console.log(`[Pipeline V2] Forcing tool_choice → ${toolChoice.name}`);
    }

    const headers = {
      "Content-Type": "application/json",
      "x-api-key": key,
      "anthropic-version": ANTHROPIC_VERSION,
    };
    // prompt-caching beta is Anthropic-only.
    if (!useGlm) headers["anthropic-beta"] = "prompt-caching-2024-07-31";

    const res = await fetch(useGlm ? OPENROUTER_MESSAGES_URL : ANTHROPIC_URL, {
      method: "POST",
      headers,
      body: JSON.stringify(body),
      signal: controller.signal,
    });
    if (!res.ok) {
      const txt = await res.text();
      throw new Error(`${useGlm ? "OpenRouter/GLM" : "Anthropic"} ${res.status}: ${txt.slice(0, 300)}`);
    }

    // Parse Anthropic SSE. Event types we care about:
    //   content_block_start  — may be {type:"text"} or {type:"tool_use", id, name}
    //   content_block_delta  — {type:"text_delta", text} or {type:"input_json_delta", partial_json}
    //   content_block_stop   — finalize current block
    //   message_delta        — carries stop_reason when the message ends
    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let leftover = "";
    const blocks = [];          // index → {type, ...}
    let accumulatedText = "";
    let stopReason = "end_turn";

    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done || controller.signal.aborted) break;
        const chunk = leftover + decoder.decode(value, { stream: true });
        leftover = "";
        const lines = chunk.split("\n");
        if (!chunk.endsWith("\n")) leftover = lines.pop();

        for (const line of lines) {
          const t = line.trim();
          if (!t.startsWith("data: ")) continue;
          const data = t.slice(6);
          if (!data) continue;
          let ev;
          try { ev = JSON.parse(data); } catch { continue; }

          switch (ev.type) {
            case "content_block_start": {
              const b = ev.content_block || {};
              blocks[ev.index] = {
                type: b.type,
                id: b.id,
                name: b.name,
                text: "",
                jsonBuf: "",
              };
              break;
            }
            case "content_block_delta": {
              const d = ev.delta || {};
              const blk = blocks[ev.index];
              if (!blk) break;
              if (d.type === "text_delta" && d.text) {
                blk.text += d.text;
                accumulatedText += d.text;
                yield d.text;      // stream to caller for TTS
              } else if (d.type === "input_json_delta" && d.partial_json != null) {
                blk.jsonBuf += d.partial_json;
              }
              break;
            }
            case "content_block_stop": {
              // nothing to do — block is finalized in the blocks[] array
              break;
            }
            case "message_delta": {
              if (ev.delta?.stop_reason) stopReason = ev.delta.stop_reason;
              break;
            }
            case "message_start": {
              // Visibility for the caching audit: log per-turn cache usage.
              const u = ev.message?.usage;
              if (u) {
                console.log(
                  `[Pipeline V2 cache] in=${u.input_tokens || 0} ` +
                  `write=${u.cache_creation_input_tokens || 0} ` +
                  `read=${u.cache_read_input_tokens || 0} phase=${phase || "?"}`
                );
              }
              break;
            }
            case "message_stop":
            case "ping":
            default:
              break;
          }
        }
      }
    } finally {
      try { reader.releaseLock?.(); } catch {}
    }

    // Collect any tool_use blocks for the outer loop to execute.
    const toolUses = [];
    for (const b of blocks) {
      if (!b) continue;
      if (b.type === "tool_use") {
        let input = {};
        try { input = b.jsonBuf ? JSON.parse(b.jsonBuf) : {}; } catch {}
        toolUses.push({ id: b.id, name: b.name, input });
      }
    }
    return { text: accumulatedText, toolUses, stopReason };
  }

  /**
   * Groq adapter — Llama 3.3 70B via OpenAI-compatible streaming SSE.
   * Returns the same shape as _anthropicStream: { text, toolUses, stopReason }.
   *
   * Translates Anthropic-shaped messages on the way in (handles user/assistant
   * string content, plus assistant arrays of {text, tool_use} blocks and user
   * arrays of {tool_result} blocks emitted by the outer tool-use loop), and
   * translates OpenAI tool_calls deltas back into the Anthropic-shaped
   * toolUses array on the way out.
   */
  async *_groqStream({ system, messages, controller, toolChoice = null, phase = null }) {
    const key = process.env.GROQ_API_KEY;
    if (!key) throw new Error("GROQ_API_KEY not set");
    const model = GROQ_MODEL;

    if (!this._loggedGroqActive) {
      console.log(`[Pipeline V2] Groq ${model} active for talk-tier (phase=${phase || "?"})`);
      this._loggedGroqActive = true;
    }

    // ----- Translate messages: Anthropic shape -> OpenAI shape ----------
    // Groq doesn't use Anthropic caching — flatten the cache-break sentinel.
    const groqSystem = typeof system === "string" ? system.split(CACHE_BREAK).join("\n\n---\n\n") : system;
    const oaMessages = [{ role: "system", content: groqSystem }];
    for (const m of messages) {
      if (m.role === "user") {
        if (typeof m.content === "string") {
          oaMessages.push({ role: "user", content: m.content });
        } else if (Array.isArray(m.content)) {
          // Tool-result blocks fan out into individual {role:"tool"} messages.
          for (const blk of m.content) {
            if (blk?.type === "tool_result") {
              oaMessages.push({
                role: "tool",
                tool_call_id: blk.tool_use_id,
                content: typeof blk.content === "string" ? blk.content : JSON.stringify(blk.content),
              });
            } else if (blk?.type === "text" && blk.text) {
              oaMessages.push({ role: "user", content: blk.text });
            }
          }
        }
      } else if (m.role === "assistant") {
        if (typeof m.content === "string") {
          oaMessages.push({ role: "assistant", content: m.content });
        } else if (Array.isArray(m.content)) {
          let textPart = "";
          const toolCalls = [];
          for (const blk of m.content) {
            if (blk?.type === "text" && blk.text) textPart += blk.text;
            else if (blk?.type === "tool_use") {
              toolCalls.push({
                id: blk.id,
                type: "function",
                function: {
                  name: blk.name,
                  arguments: JSON.stringify(blk.input || {}),
                },
              });
            }
          }
          const asst = { role: "assistant", content: textPart || null };
          if (toolCalls.length) asst.tool_calls = toolCalls;
          oaMessages.push(asst);
        }
      }
    }

    // ----- Translate toolChoice ----------------------------------------
    let oaToolChoice;
    if (toolChoice?.type === "tool" && toolChoice.name) {
      oaToolChoice = { type: "function", function: { name: toolChoice.name } };
    }

    // Phase-specific tool filtering for Groq — mirrors Anthropic PHASE_TOOLS logic
    const groqPhaseTools = phase && PHASE_TOOLS[phase] !== undefined
      ? GROQ_TOOLS.filter(t => PHASE_TOOLS[phase].includes(t.function.name))
      : GROQ_TOOLS;

    const body = {
      model,
      messages: oaMessages,
      temperature: 0.4,
      max_tokens: 512,
      stream: true,
    };
    if (groqPhaseTools.length > 0) {
      body.tools = groqPhaseTools;
    }
    if (oaToolChoice) {
      body.tool_choice = oaToolChoice;
      console.log(`[Pipeline V2] (Groq) Forcing tool_choice → ${oaToolChoice.function.name}`);
    }

    const res = await fetch(GROQ_API_URL, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Authorization": `Bearer ${key}`,
      },
      body: JSON.stringify(body),
      signal: controller.signal,
    });
    if (!res.ok) {
      const txt = await res.text();
      throw new Error(`Groq ${res.status}: ${txt.slice(0, 300)}`);
    }

    // ----- Parse OpenAI SSE --------------------------------------------
    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let leftover = "";
    let accumulatedText = "";
    let stopReason = "end_turn";
    // Tool calls accumulated by index. Groq streams partial JSON in the
    // function.arguments field across multiple deltas.
    const toolCallsByIndex = new Map();

    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done || controller.signal.aborted) break;
        const chunk = leftover + decoder.decode(value, { stream: true });
        leftover = "";
        const lines = chunk.split("\n");
        if (!chunk.endsWith("\n")) leftover = lines.pop();

        for (const line of lines) {
          const t = line.trim();
          if (!t.startsWith("data: ")) continue;
          const data = t.slice(6);
          if (!data || data === "[DONE]") continue;
          let ev;
          try { ev = JSON.parse(data); } catch { continue; }

          const choice = ev.choices?.[0];
          if (!choice) continue;

          const delta = choice.delta || {};
          if (typeof delta.content === "string" && delta.content) {
            accumulatedText += delta.content;
            yield delta.content;
          }
          if (Array.isArray(delta.tool_calls)) {
            for (const tc of delta.tool_calls) {
              const idx = tc.index ?? 0;
              let acc = toolCallsByIndex.get(idx);
              if (!acc) {
                acc = { id: "", name: "", argsBuf: "" };
                toolCallsByIndex.set(idx, acc);
              }
              if (tc.id) acc.id = tc.id;
              if (tc.function?.name) acc.name = tc.function.name;
              if (tc.function?.arguments) acc.argsBuf += tc.function.arguments;
            }
          }
          if (choice.finish_reason) {
            stopReason = choice.finish_reason === "tool_calls" ? "tool_use" : "end_turn";
          }
        }
      }
    } finally {
      try { reader.releaseLock?.(); } catch {}
    }

    // ----- Build Anthropic-shape toolUses ------------------------------
    const toolUses = [];
    for (const [, acc] of toolCallsByIndex) {
      if (!acc.name) continue;
      let input = {};
      try { input = acc.argsBuf ? JSON.parse(acc.argsBuf) : {}; } catch {}
      toolUses.push({ id: acc.id || `call_${Math.random().toString(36).slice(2, 10)}`, name: acc.name, input });
    }
    if (toolUses.length && stopReason !== "tool_use") stopReason = "tool_use";

    return { text: accumulatedText, toolUses, stopReason };
  }

  async _streamEngineToTTS(asyncIter) {
    if (this._closed) return;
    const myTurn = (this._turnSeq = (this._turnSeq || 0) + 1);
    let fullResponse = "";
    let sentenceBuffer = "";
    // The FIRST complete sentence of a turn (a short filler / opening beat like
    // "Alright, Sam.") speaks immediately, even under MIN_CHUNK_CHARS, so it
    // is not buffered behind the LLM answer. The rest of the turn batches normally.
    let firstFlush = true;
    try {
      for await (const chunk of asyncIter) {
        if (this._closed) break;
        fullResponse += chunk;
        sentenceBuffer += chunk;
        const minChars = firstFlush ? 4 : MIN_CHUNK_CHARS;
        if (SENTENCE_END_RE.test(sentenceBuffer) && sentenceBuffer.trim().length >= minChars) {
          const s = sentenceBuffer.trim();
          // After a live kill, drop a bare ack opener ("Of course.") from the
          // audio: under rapid barges only these openers survive each cycle,
          // airing as fragment spam. Kept in fullResponse for the transcript.
          if (s && firstFlush && this._isBareAckOpener(s)
              && this._lastLiveKillAt && Date.now() - this._lastLiveKillAt < 4000) {
            console.log(`[Pipeline V2] Ack opener suppressed after live kill: "${s}"`);
          } else if (s) {
            this._sendToTTS(s);
          }
          sentenceBuffer = "";
          firstFlush = false;
        }
      }
      if (sentenceBuffer.trim()) this._sendToTTS(sentenceBuffer.trim());
      await this._processTTSQueue();
      if (fullResponse) {
        // The stored transcript must say what the caller HEARD, not what was
        // generated (the QA grader reads it): trim at the barge point.
        const cut = this._turnCut && this._turnCut.turn === myTurn ? this._turnCut : null;
        let said = fullResponse;
        if (cut) {
          this._turnCut = null;
          const at = cut.text ? fullResponse.indexOf(cut.text) : -1;
          const end = at >= 0 ? at + cut.spokenText.length : (cut.unspoken.length ? fullResponse.indexOf(cut.unspoken[0]) : -1);
          if (end >= 0) said = fullResponse.slice(0, end).trim() + " [cut off by the caller here]";
        }
        this._onTranscript({ role: "assistant", text: said, at: Date.now() });
        console.log(`[Pipeline V2] Assistant: "${said.slice(0, 120)}..."`);
      }
    } catch (err) {
      if (err?.name === "AbortError") return;
      console.error("[Pipeline V2] Engine stream error:", err.message);
      this._onError(err);
    }
  }

  // -------------------------------------------------------------------------
  // OpenRouter LLM
  // -------------------------------------------------------------------------

  async _sendToLLM() {
    if (this._closed) return;

    const controller = new AbortController();
    this._llmAbortController = controller;

    // Sanitize history — remove orphaned tool_calls and orphaned tool responses.
    // Interrupts mid-tool-call can leave assistant messages with tool_calls but no
    // matching tool response, or tool responses with no preceding tool_calls.
    // Both cause the LLM to reject the request with a 400 error.
    const sanitizedHistory = [];
    // First pass: collect all valid tool_call IDs from assistant messages that have matching responses
    const allToolCallIds = new Set();
    const allToolResponseIds = new Set();
    for (const msg of this._history) {
      if (msg.role === "assistant" && msg.tool_calls) {
        for (const tc of msg.tool_calls) allToolCallIds.add(tc.id);
      }
      if (msg.role === "tool" && msg.tool_call_id) {
        allToolResponseIds.add(msg.tool_call_id);
      }
    }
    // IDs that have both a call and a response
    const completeIds = new Set([...allToolCallIds].filter(id => allToolResponseIds.has(id)));

    for (let i = 0; i < this._history.length; i++) {
      const msg = this._history[i];

      // Skip orphaned tool responses (no matching tool_calls message)
      if (msg.role === "tool" && msg.tool_call_id && !completeIds.has(msg.tool_call_id)) {
        continue;
      }

      // Handle assistant messages with tool_calls
      if (msg.role === "assistant" && msg.tool_calls && msg.tool_calls.length > 0) {
        const validCalls = msg.tool_calls.filter(tc => completeIds.has(tc.id));
        if (validCalls.length === 0) {
          // All tool_calls are orphaned — replace with just the content
          if (msg.content) {
            sanitizedHistory.push({ role: "assistant", content: msg.content });
          }
          continue;
        } else if (validCalls.length < msg.tool_calls.length) {
          // Some tool_calls are orphaned — keep only the valid ones
          sanitizedHistory.push({ ...msg, tool_calls: validCalls });
          continue;
        }
      }

      sanitizedHistory.push(msg);
    }

    // Build request body — route directly to model provider
    const body = {
      model: this._model,
      messages: sanitizedHistory,
      temperature: this._temperature,
      stream: true,
      max_tokens: 150, // Cap response length for faster TTS
    };

    // Add tools if provided
    if (this._tools.length > 0) {
      body.tools = this._tools.map((t) => {
        // Normalize from OpenAI session format to chat completions format
        if (t.type === "function" && !t.function) {
          return {
            type: "function",
            function: {
              name: t.name,
              description: t.description,
              parameters: t.parameters,
            },
          };
        }
        return t;
      });
    }

    console.log(`[Pipeline] Sending to LLM (${this._history.length} messages, model: ${this._model})`);

    try {
      const response = await fetch(OPENROUTER_URL, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: `Bearer ${this._orKey}`,
          "HTTP-Referer": OPENROUTER_REFERER,
          "X-Title": OPENROUTER_TITLE,
        },
        body: JSON.stringify(body),
        signal: controller.signal,
      });

      if (!response.ok) {
        const errText = await response.text();
        throw new Error(`OpenRouter ${response.status}: ${errText.slice(0, 200)}`);
      }

      await this._processLLMStream(response.body, controller);
    } catch (err) {
      if (err.name === "AbortError") {
        console.log("[Pipeline] LLM request aborted (interrupt)");
        return;
      }
      console.error("[Pipeline] LLM error:", err.message);
      this._onError(err);
    } finally {
      if (this._llmAbortController === controller) {
        this._llmAbortController = null;
      }
    }
  }

  async _processLLMStream(body, controller) {
    const reader = body.getReader();
    const decoder = new TextDecoder();

    let fullResponse = "";
    let sentenceBuffer = "";
    let toolCalls = {}; // index -> { id, name, arguments }
    let hasToolCalls = false;

    try {
      let leftover = "";

      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        if (controller.signal.aborted) break;

        const chunk = leftover + decoder.decode(value, { stream: true });
        leftover = "";

        const lines = chunk.split("\n");

        // If the last line is incomplete (no trailing newline), save it
        if (!chunk.endsWith("\n")) {
          leftover = lines.pop();
        }

        for (const line of lines) {
          const trimmed = line.trim();
          if (!trimmed || !trimmed.startsWith("data: ")) continue;

          const data = trimmed.slice(6);
          if (data === "[DONE]") continue;

          let parsed;
          try {
            parsed = JSON.parse(data);
          } catch {
            continue;
          }

          const delta = parsed.choices?.[0]?.delta;
          if (!delta) continue;

          // Handle text content
          if (delta.content) {
            fullResponse += delta.content;
            sentenceBuffer += delta.content;

            // Check if we have a complete sentence to send to TTS.
            // Require minimum length so single-letter confirmations ("A.", "5.")
            // don't trigger per-letter TTS calls — they get buffered into the
            // next meaningful chunk instead.
            if (
              SENTENCE_END_RE.test(sentenceBuffer) &&
              sentenceBuffer.trim().length >= MIN_CHUNK_CHARS
            ) {
              const sentence = sentenceBuffer.trim();
              if (sentence) {
                this._sendToTTS(sentence);
              }
              sentenceBuffer = "";
            }
          }

          // Handle tool calls
          if (delta.tool_calls) {
            hasToolCalls = true;
            for (const tc of delta.tool_calls) {
              const idx = tc.index ?? 0;
              if (!toolCalls[idx]) {
                toolCalls[idx] = {
                  id: tc.id || "",
                  name: tc.function?.name || "",
                  arguments: "",
                };
              }
              if (tc.id) toolCalls[idx].id = tc.id;
              if (tc.function?.name) toolCalls[idx].name = tc.function.name;
              if (tc.function?.arguments) {
                toolCalls[idx].arguments += tc.function.arguments;
              }
            }
          }
        }
      }
    } catch (err) {
      if (err.name === "AbortError") return;
      throw err;
    }

    if (controller.signal.aborted) return;

    // Flush any remaining text in the sentence buffer
    if (sentenceBuffer.trim()) {
      this._sendToTTS(sentenceBuffer.trim());
      sentenceBuffer = "";
    }

    // Flush TTS to get remaining audio
    this._flushTTS();

    // Record assistant response in history
    if (hasToolCalls) {
      const toolCallArray = Object.values(toolCalls);
      const assistantMsg = {
        role: "assistant",
        content: fullResponse || null,
        tool_calls: toolCallArray.map((tc) => ({
          id: tc.id,
          type: "function",
          function: {
            name: tc.name,
            arguments: tc.arguments,
          },
        })),
      };
      this._history.push(assistantMsg);

      if (fullResponse) {
        this._onTranscript({ role: "assistant", text: fullResponse, at: Date.now() });
      }

      // Emit tool calls
      for (const tc of toolCallArray) {
        let parsedArgs = {};
        try {
          parsedArgs = JSON.parse(tc.arguments);
        } catch {
          parsedArgs = { raw: tc.arguments };
        }
        console.log(`[Pipeline] Tool call: ${tc.name}(${tc.arguments.slice(0, 100)})`);
        this._onToolCall(tc.name, parsedArgs, tc.id);
      }
    } else if (fullResponse) {
      this._history.push({ role: "assistant", content: fullResponse });
      this._onTranscript({ role: "assistant", text: fullResponse, at: Date.now() });
      console.log(`[Pipeline] Assistant: "${fullResponse.slice(0, 120)}..."`);
    }
  }

  // -------------------------------------------------------------------------
  // Deepgram TTS (HTTP streaming — Aura voices, uses same API key as STT)
  // Sentences are spoken immediately as they arrive from the LLM.
  // -------------------------------------------------------------------------

  // Record text on rolling echo buffer. Called for BOTH sides:
  //   - Sophie's TTS text (self-echo) — caller's phone speaker → back via PSTN
  //   - Caller's transcripts (caller-echo) — long-haul PSTN reflects user voice 1-2s later
  _pushEcho(text, source = "caller") {
    if (!text || typeof text !== "string") return;
    const norm = text.toLowerCase().replace(/[^a-z0-9 ]+/g, " ").replace(/\s+/g, " ").trim();
    if (!norm) return;
    this._echoBuffer.push({ text: norm, at: Date.now(), source });
    // Keep last 6 seconds only
    const cutoff = Date.now() - 6000;
    while (this._echoBuffer.length && this._echoBuffer[0].at < cutoff) this._echoBuffer.shift();
  }

  // Returns true if the candidate transcript looks like an echo of something
  // recently spoken by either side within ECHO_WINDOW_MS.
  _looksLikeEcho(candidate) {
    if (!candidate) return false;
    const norm = candidate.toLowerCase().replace(/[^a-z0-9 ]+/g, " ").replace(/\s+/g, " ").trim();
    if (!norm || norm.length < 2) return false;
    const now = Date.now();
    const ECHO_WINDOW_MS = 4000;
    const cWordsArr = norm.split(" ").filter(w => w.length >= 2);
    for (const entry of this._echoBuffer) {
      // A PSTN reflection of the caller's OWN voice arrives 1-2 s later; the
      // same words 3 s+ later are a new utterance ("Hello?" x4 from one caller
      // Sep 17 2026 - every repeat was dropped as self-echo).
      const windowMs = entry.source === "caller" ? 2000 : ECHO_WINDOW_MS;
      if (now - entry.at > windowMs) continue;
      // A one/two-word transcript ("Hi.", "Yes.", "No.", "Okay.", "Speaking.")
      // is an ANSWER, not an echo, unless it is exactly what was just said (a
      // "Sure." filler bouncing back). Substring matching let "hi" inside
      // "hi is that sam" kill 95 greetings and "yes" inside "yes or no"
      // kill real answers on Sep 17 2026 (310 of 453 suppressions).
      if (cWordsArr.length < 3) {
        if (entry.text === norm) return true;
        continue;
      }
      const eWordsArr = entry.text.split(" ").filter(w => w.length >= 2);
      // Transcript is a fragment of what was just said, or (for a spoken
      // phrase of 3+ words) the phrase sits inside the transcript.
      if (entry.text.includes(norm)) return true;
      if (eWordsArr.length >= 3 && norm.includes(entry.text)) return true;
      // Short-window exact-word overlap >= 60%
      const cWords = new Set(cWordsArr);
      const eWords = new Set(eWordsArr);
      if (cWords.size >= 2 && eWords.size >= 1) {
        let overlap = 0;
        for (const w of cWords) if (eWords.has(w)) overlap++;
        if (overlap / cWords.size >= 0.6) return true;
      }
    }
    return false;
  }

  // Confirm-on-unclear: speak a short pre-canned "sorry, didn't catch that"
  // and re-ask, instead of silently dropping a low-confidence utterance.
  // Latency-neutral: fixed string → straight to TTS, no LLM round-trip. The
  // engine is intentionally NOT advanced, so phase state can't move off a
  // mishearing — Sophie simply waits for the caller to repeat themselves.
  _maybeClarify() {
    if (this._closed) return;

    // Only clarify when Sophie is genuinely awaiting an answer. If she is
    // speaking or an LLM turn is in flight, the low-confidence audio is almost
    // certainly echo/barge noise — keep dropping it silently (no re-prompt loop).
    const sophieIdle = !this._ttsProcessing && this._ttsQueue.length === 0 && !this._llmAbortController;
    if (!sophieIdle) return;

    // Cooldown so a continuously bad line doesn't fire back-to-back re-prompts.
    const now = Date.now();
    if (this._lastClarifyAt && (now - this._lastClarifyAt) < CLARIFY_COOLDOWN_MS) return;
    this._lastClarifyAt = now;

    // Vary phrasing across consecutive misses; escalate to a bad-line message
    // after 3 in a row so it doesn't sound robotic or stuck.
    this._clarifyStreak += 1;
    const line = this._clarifyStreak >= 3
      ? BAD_LINE_LINES[(this._clarifyStreak - 3) % BAD_LINE_LINES.length]
      : CLARIFY_LINES[(this._clarifyStreak - 1) % CLARIFY_LINES.length];

    console.log(`[Pipeline] Confirm-on-unclear re-prompt (streak ${this._clarifyStreak}): "${line}"`);
    this._onTranscript?.({ role: "assistant", text: line, at: now });
    this._sendToTTS(line); // _sendToTTS handles echo-guard + drives the queue
  }

  // Fire an instant acknowledgment beat only when the caller interrupted (recent
  // barge) or asked a question — and not on a trivial 1-word reply (those advance
  // deterministically and don't feel slow). Keeps the beat from sounding robotic.
  _shouldAcknowledge(text) {
    const t = String(text || "").trim();
    if (t.split(/\s+/).filter(Boolean).length < 2) return false;
    const wasInterrupted = this._lastBargeAt && (Date.now() - this._lastBargeAt) < 2500;
    const isQuestion = /\?\s*$/.test(t)
      || /^(who|what|how|why|when|where|which|can|could|would|is|are|do|does|did|will|should|sorry|wait|hold)\b/i.test(t);
    return Boolean(wasInterrupted || isQuestion);
  }

  // A sentence that is ONLY an acknowledgment beat ("Of course.", "Right
  // then.") — content-free, safe to drop from audio after a live kill.
  // Anything carrying information ("No problem — someone will call you") has
  // more words and never matches.
  _isBareAckOpener(text) {
    const t = String(text || "").toLowerCase().replace(/[^a-z\s]/g, "").replace(/\s+/g, " ").trim();
    return /^(sure|of course|right|okay|ok|right then|got it|alright|i see|understood|no problem|certainly|absolutely)$/.test(t);
  }

  // Pick a varied beat that's actually pre-cached (so it plays instantly),
  // avoiding an immediate repeat.
  _pickAckBeat() {
    const ready = ACK_BEATS.filter(b => this._ttsCache.has(b));
    if (!ready.length) return null;
    let pool = ready.filter(b => b !== this._lastAckBeat);
    if (!pool.length) pool = ready;
    const beat = pool[this._ackCount++ % pool.length];
    this._lastAckBeat = beat;
    return beat;
  }

  _sendToTTS(text) {
    if (this._closed || !text) return;
    // One-shot per turn: measure utterance→first-speech latency. Include call
    // elapsed so we can see if the slow Sonnet model (swaps in after 60s) is
    // the cost vs STT endpointing/LLM/TTS.
    if (this._respStartedAt && !this._respLogged) {
      this._respLogged = true;
      const elapsed = this._sessionStartedAt ? Math.round((Date.now() - this._sessionStartedAt) / 1000) : "?";
      console.log(`[Pipeline] ⏱ utterance→first-speech: ${Date.now() - this._respStartedAt}ms (call ${elapsed}s in)`);
    }
    this._pushEcho(text, "tts");
    // No ellipsis injection — TTS engine handles natural prosody.
    // Previously injected " ... " at sentence boundaries was voicing as
    // 200-400ms audible pauses on DG Aura over PSTN, sounding like
    // stutter/breakup on long-haul mobile paths (confirmed by silence-detect
    // on Sophie channel of CA5b5603c3... — 161/221/380ms gaps).
    this._ttsQueue.push(text);
    this._processTTSQueue();
  }

  async _flushTTS() {
    // No-op — sentences are sent immediately now
  }

  async _processTTSQueue() {
    if (this._ttsProcessing || this._closed) return;
    if (this._ttsQueue.length === 0) return;

    this._ttsProcessing = true;
    // Mark the start of this speaking run (once per turn, not per sentence).
    if (this._speechRunStartedAt == null) {
      this._speechRunStartedAt = Date.now();
      this._helloRunCount = 0; // repeated-hello barge counts per speaking run
    }

    while (this._ttsQueue.length > 0 && !this._closed) {
      const text = this._ttsQueue.shift();
      if (!text.trim()) continue;
      this._currentSentence = text; // read by interrupt() on a live kill
      await this._speakSentence(text);
      this._currentSentence = null;
    }

    this._ttsProcessing = false;
    this._speechRunStartedAt = null;
    // Turn truly over (queue drained AND no LLM generating — the queue also
    // drains mid-turn in the filler→body gap, where the guard must stay armed):
    // stop treating repeats of the last utterance as already-being-answered.
    if (!this._llmAbortController) {
      this._answeringUtterance = null;
      // Backchannel replay (Jul 6): a bare ack the guard swallowed DURING the
      // final sentence was the caller answering early (A caller's "Yep." to
      // the consent question, Jul 3 — call died unbooked). Now that Sophie is
      // idle, run it through the engine like any normal reply. Acks from
      // earlier sentences stay dropped — those are listening cues.
      // ONLY at the yes/no gates: STT finalizes 1-2s late, so speech from an
      // earlier sentence can timestamp inside the final one — replaying at
      // identity_intro turned Hassan's "Hi. Hello?" greeting-back into
      // caller_spoke and launched the pitch over the how-are-you exchange
      // (Jul 6 live). At the gates a bare ack IS the pending answer; anywhere
      // else the dead-air watchdog is the safer recovery.
      // opener added Sep 16 2026: a "Hello?" over "Hi, is that <name>?" was
      // stashed and never replayed → 6s of silence and three hellos before she
      // got the intro. At the opener a hello IS the reply.
      const ack = this._pendingAck;
      this._pendingAck = null;
      const phaseNow = this._engine?.machine?.phase || "";
      // identity_intro added Sep 18 2026: a "Hello?" / "Yes." over "how are you
      // today?" was stashed and dropped 18x on Sep 17 -> 7 s silence, "Are you
      // there?", intro repeated, caller gone. A bare greeting re-prompts the intro
      // (engine DET_REPROMPT), a yes/fine advances - nothing else replays there.
      const gatePhase = /^(opener|identity_intro|confirm_handoff|pitch_interest_gate)$/.test(phaseNow);
      // A deterministic block is ONE TTS unit (the 27s pitch), so "during the
      // final sentence" covered the whole block: an "Uh-huh." from 10s earlier
      // was replayed as the answer and produced "didn't catch that, yes or no?"
      // over the caller's real reply (Sep 16 2026). Replay only
      // an ack from the last 4s of speech, and at the yes/no gates only a clear
      // yes/no word (the opener replays the greeting itself).
      const recent = !!ack && ack.at >= Math.max(this._lastSentenceStartedAt || Infinity, Date.now() - 4000);
      const INTRO_ACK_RE = /^(hi|hello|hiya|hey|yes|yeah|yep|good|fine|okay|ok|alright|not bad)[\s.,!?]*$/i;
      const usable = recent && (phaseNow === "opener" || FAST_PATH_RE.test(String(ack.text || "").trim())
        || (phaseNow === "identity_intro" && INTRO_ACK_RE.test(String(ack.text || "").trim())));
      if (ack && gatePhase && usable) {
        console.log(`[Pipeline] Replaying backchannel from final sentence: "${ack.text}"`);
        this._processUtterance(ack.text, { replayed: true }).catch((e) => console.error("[Pipeline] ack replay error:", e.message));
      } else if (ack && ack.at >= (this._lastSentenceStartedAt || Infinity)) {
        const why = !gatePhase ? `phase ${phaseNow || "?"} is not a yes/no gate` : !recent ? "older than 4s (listening cue mid-block)" : "not a clear yes/no";
        console.log(`[Pipeline] Backchannel from final sentence NOT replayed (${why}): "${ack.text}"`);
      }
    }
  }

  // PCM 16-bit signed LE to ulaw conversion
  _pcmToUlaw(pcmBuf) {
    const ulawBuf = Buffer.alloc(pcmBuf.length / 2);
    for (let i = 0; i < ulawBuf.length; i++) {
      let sample = pcmBuf.readInt16LE(i * 2);
      // Clamp
      const sign = sample < 0 ? 0x80 : 0x00;
      if (sample < 0) sample = -sample;
      sample = Math.min(sample, 32635);
      sample += 132; // bias
      // Find segment
      let exp = 7;
      for (let e = 0; e < 8; e++) {
        if (sample < (1 << (e + 8))) { exp = e; break; }
      }
      const mantissa = (sample >> (exp + 3)) & 0x0F;
      ulawBuf[i] = ~(sign | (exp << 4) | mantissa) & 0xFF;
    }
    return ulawBuf;
  }

  /**
   * Pre-generate TTS audio for deterministic lines at session start.
   * Cached as mulaw Buffers — sent instantly when needed, saving 200-400ms.
   */
  async _precacheTTS(lines) {
    if (!lines.length) return;
    // Generate cached lines with the SAME engine/voice as the live TTS, so the
    // instant fillers ("Sure.", "Right.") don't sound like a different person
    // than her ElevenLabs speech. ElevenLabs when that's the active provider,
    // otherwise Deepgram. Buffer format is identical (raw L16 @ outRate / µ-law).
    const useEL = this._ttsProvider === "elevenlabs" && this._elKey;
    const useCart = this._ttsProvider === "cartesia" && this._cartesiaKey;
    const useInw = this._ttsProvider === "inworld" && this._inworldKey;
    if (!useEL && !useCart && !useInw && !this._dgKey) return;
    const start = Date.now();
    // Throttle to a few at a time — flooding ElevenLabs' simultaneous-request
    // cap fails the overflow AND can delay the live greeting. A small pool
    // keeps headroom so the opener always gets a connection.
    const CONC = 2;
    const queue = [...lines];
    const worker = async () => {
      while (queue.length) {
        // Same normalization as _speakSentence — it looks the cache up by the
        // NORMALIZED text, so an un-normalized key never hits (brand-bearing
        // lines were silently re-synthesized live on every call).
        const text = normalizeBrandForTTS(spellAbbrevForTTS(queue.shift()));
        try {
          const buf = useEL ? await this._ttsBufferElevenLabs(text)
            : useCart ? await this._ttsBufferCartesia(text)
            : useInw ? await this._ttsBufferInworld(text)
            : await this._ttsBufferDeepgram(text);
          if (buf && buf.length) this._ttsCache.set(text, buf);
        } catch {}
      }
    };
    await Promise.all(Array.from({ length: Math.min(CONC, lines.length) }, () => worker()));
    console.log(`[Pipeline] Pre-cached ${this._ttsCache.size}/${lines.length} TTS lines (${this._ttsProvider}) in ${Date.now() - start}ms`);
  }

  // Deepgram speed: append &speed= ONLY for Aura-2 voices (aura-2-*). Aura-1
  // voices (e.g. aura-athena-en) silently ignore it — which is exactly why
  // speed control "worked on pandora but not athena". lower = slower.
  _dgSpeedParam(voice) {
    const s = this._deepgramSpeed;
    if (!s || !/^aura-2-/.test(String(voice || ""))) return "";
    return `&speed=${encodeURIComponent(s)}`;
  }

  // Single Deepgram /v1/speak URL builder — used by both the pre-cache buffer
  // path and the live speak path (the string was previously duplicated verbatim).
  _dgUrl(voice) {
    return `https://api.deepgram.com/v1/speak?model=${voice}&encoding=${this._audioEncoding}&sample_rate=${this._audioOutSampleRate}&container=none${this._dgSpeedParam(voice)}`;
  }

  // Fetch a full TTS clip as a raw audio buffer in the pipeline's playback
  // format (linear16 @ outRate, or µ-law 8k) — used to pre-cache instant lines.
  async _ttsBufferDeepgram(text) {
    const voice = this._voice || "aura-luna-en";
    const url = this._dgUrl(voice);
    const res = await fetch(url, {
      method: "POST",
      headers: { Authorization: `Token ${this._dgKey}`, "Content-Type": "application/json" },
      body: JSON.stringify({ text }),
    });
    if (!res.ok) return null;
    return Buffer.from(await res.arrayBuffer());
  }

  async _ttsBufferElevenLabs(text) {
    const isL16 = this._audioEncoding === "linear16";
    const outRate = this._audioOutSampleRate || 16000;
    const outputFormat = isL16 ? `pcm_${outRate}` : "ulaw_8000";
    const voiceId = this._elevenlabsVoiceId || "Xb7hH8MSUJpSbSDYk0k2";
    const modelId = this._elevenlabsModelId || "eleven_flash_v2_5";
    const url = `https://api.elevenlabs.io/v1/text-to-speech/${encodeURIComponent(voiceId)}/stream?output_format=${outputFormat}`;
    const res = await fetch(url, {
      method: "POST",
      headers: { "xi-api-key": this._elKey, "Content-Type": "application/json", "Accept": isL16 ? "audio/pcm" : "audio/basic" },
      body: JSON.stringify({
        text,
        model_id: modelId,
        language_code: "en",
        voice_settings: { stability: 0.75, similarity_boost: 0.75, style: 0, use_speaker_boost: true },
      }),
    });
    if (!res.ok) return null;
    return Buffer.from(await res.arrayBuffer());
  }

  // Cartesia Sonic TTS. Shared request — raw PCM in the playback format:
  // pcm_s16le @ outRate on FreeSWITCH (L16), pcm_mulaw @ 8k on Twilio. The
  // British female voice comes from the voiceId (accent ∈ voice, not model).
  _cartesiaFetch(text, controller) {
    const isL16 = this._audioEncoding === "linear16";
    const encoding = isL16 ? "pcm_s16le" : "pcm_mulaw";
    const sampleRate = isL16 ? (this._audioOutSampleRate || 16000) : 8000;
    const opts = {
      method: "POST",
      headers: {
        "X-API-Key": this._cartesiaKey,
        "Cartesia-Version": "2026-03-01",
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        model_id: this._cartesiaModel || "sonic-2",
        transcript: text,
        voice: { mode: "id", id: this._cartesiaVoiceId || "a01c369f-6d2d-4185-bc20-b32c225eab70" },
        output_format: { container: "raw", encoding, sample_rate: sampleRate },
        language: "en",
        speed: this._cartesiaSpeed || "normal",
      }),
    };
    if (controller) opts.signal = controller.signal;
    return fetch("https://api.cartesia.ai/tts/bytes", opts);
  }

  // Live Cartesia TTS — paces the raw frames out like the Deepgram path. Falls
  // back to Deepgram on error so the caller never hears silence.
  // Inworld TTS (sync endpoint). Returns JSON {audioContent: base64}. We request
  // the output rate to MATCH the call path exactly (LINEAR16 @ outRate on FS,
  // MULAW @ 8k on Twilio) so no resampling is needed, then strip the WAV header
  // and pace frames like Cartesia. Falls back to Deepgram on error.
  _inworldFetch(text, controller) {
    const isL16 = this._audioEncoding === "linear16";
    const audioEncoding = isL16 ? "LINEAR16" : "MULAW";
    const sampleRateHertz = isL16 ? (this._audioOutSampleRate || 16000) : 8000;
    const opts = {
      method: "POST",
      headers: {
        "Authorization": "Basic " + this._inworldKey,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        text,
        voiceId: this._inworldVoiceId || "Olivia",
        modelId: this._inworldModel || "inworld-tts-1",
        audioConfig: { audioEncoding, sampleRateHertz },
      }),
    };
    if (controller) opts.signal = controller.signal;
    return fetch("https://api.inworld.ai/tts/v1/voice", opts);
  }

  // Decode Inworld's base64 response to raw playback frames (strip RIFF/WAV
  // header for LINEAR16; raw MULAW has none).
  async _inworldDecode(res) {
    const json = await res.json();
    const b64 = json.audioContent || json.audio_content || "";
    let buf = Buffer.from(b64, "base64");
    if (buf.length > 12 && buf.slice(0, 4).toString("latin1") === "RIFF") {
      const di = buf.indexOf(Buffer.from("data"));
      if (di >= 0) buf = buf.subarray(di + 8); // skip 'data' tag + 4-byte size
    }
    return buf;
  }

  async _speakInworld(text, controller) {
    let res;
    try {
      res = await this._inworldFetch(text, controller);
    } catch (e) {
      if (controller?.signal?.aborted) return;
      console.warn(`[Pipeline] Inworld fetch failed — falling back to Deepgram:`, e.message);
      return this._speakDeepgram(text, controller);
    }
    if (!res.ok) {
      const errBody = await res.text().catch(() => "");
      console.error(`[Pipeline] Inworld TTS error ${res.status}:`, errBody.slice(0, 300));
      if (!controller?.signal?.aborted) return this._speakDeepgram(text, controller);
      return;
    }
    const buf = await this._inworldDecode(res);
    if (!buf.length || controller?.signal?.aborted) return;
    this._ttsPlaying = true;
    this._ttsStartedAt = Date.now();
    const FRAME_MS = 20;
    const bytesPerSample = this._audioEncoding === "linear16" ? 2 : 1;
    const rate = this._audioOutSampleRate || (this._audioEncoding === "linear16" ? 16000 : 8000);
    const FRAME_SIZE = Math.round((rate / 1000) * FRAME_MS * bytesPerSample);
    let nextFrameTime = Date.now();
    for (let off = 0; off < buf.length; off += FRAME_SIZE) {
      if (this._closed || controller?.signal?.aborted) break;
      this._onAudio(buf.subarray(off, off + FRAME_SIZE).toString("base64"));
      const now = Date.now();
      const wait = nextFrameTime - now;
      if (wait > 0) await new Promise(r => setTimeout(r, wait));
      nextFrameTime = Math.max(now, nextFrameTime) + FRAME_MS;
    }
    this._ttsPlaying = false;
  }

  async _ttsBufferInworld(text) {
    let res;
    try { res = await this._inworldFetch(text, null); } catch { return null; }
    if (!res.ok) return null;
    return await this._inworldDecode(res);
  }

  async _speakCartesia(text, controller) {
    let res;
    try {
      res = await this._cartesiaFetch(text, controller);
    } catch (e) {
      if (controller?.signal?.aborted) return;
      console.warn(`[Pipeline] Cartesia fetch failed — falling back to Deepgram:`, e.message);
      return this._speakDeepgram(text, controller);
    }
    if (!res.ok) {
      const errBody = await res.text().catch(() => "");
      console.error(`[Pipeline] Cartesia TTS error ${res.status}:`, errBody.slice(0, 300));
      if (!controller?.signal?.aborted) return this._speakDeepgram(text, controller);
      return;
    }
    // Already in the target encoding (no µ-law conversion needed).
    await this._streamAudioResponse(res.body, controller, false);
  }

  // Full Cartesia clip as a raw buffer — used to pre-cache instant lines.
  async _ttsBufferCartesia(text) {
    let res;
    try { res = await this._cartesiaFetch(text, null); } catch { return null; }
    if (!res.ok) return null;
    return Buffer.from(await res.arrayBuffer());
  }

  /**
   * Send pre-cached mulaw audio directly to Twilio — no TTS round-trip.
   */
  async _speakCached(text) {
    const buf = this._ttsCache.get(text);
    if (!buf) return false;
    console.log(`[Pipeline] TTS (cached): "${text.slice(0, 60)}..."`);
    this._ttsPlaying = true;
    this._ttsStartedAt = Date.now();
    // Frame size MUST match the cached buffer's format. The cache is fetched at
    // this._audioOutSampleRate in this._audioEncoding: Twilio mulaw 8k = 160B/20ms
    // (1 byte/sample); FreeSWITCH L16 8k = 320B/20ms (2 bytes/sample). The old
    // hardcoded 160 shipped only 10ms of L16 audio per 20ms tick on FreeSWITCH →
    // choppy/broken cached lines. Compute it like _streamAudioResponse does.
    const FRAME_DURATION_MS = 20;
    const _bytesPerSample = this._audioEncoding === "linear16" ? 2 : 1;
    const FRAME_SIZE = Math.round((this._audioOutSampleRate / 1000) * FRAME_DURATION_MS * _bytesPerSample);
    let nextFrameTime = Date.now();
    for (let offset = 0; offset < buf.length; offset += FRAME_SIZE) {
      if (this._closed || (this._ttsAbort && this._ttsAbort.signal.aborted)) break;
      const frame = buf.subarray(offset, offset + FRAME_SIZE);
      this._onAudio(frame.toString("base64"));
      const now = Date.now();
      const wait = nextFrameTime - now;
      if (wait > 0) await new Promise(r => setTimeout(r, wait));
      nextFrameTime = Math.max(now, nextFrameTime) + FRAME_DURATION_MS;
    }
    this._ttsPlaying = false;
    return true;
  }

  async _speakSentence(text) {
    // Timestamp each sentence start — the backchannel-replay check uses it to
    // tell an answer during the turn's FINAL sentence from a mid-turn listening cue.
    this._lastSentenceStartedAt = Date.now();
    // Spell configured abbreviations (TTS_SPELL_OUT) letter by letter.
    text = spellAbbrevForTTS(text);
    // Stop Deepgram spelling/garbling brand names ("Brand-2-Go" → "B-R-A-N-D...").
    text = normalizeBrandForTTS(text);
    const controller = new AbortController();
    this._ttsAbort = controller;

    try {
      // Check TTS cache first — instant playback, no Deepgram round-trip
      if (this._ttsCache.has(text)) {
        await this._speakCached(text);
        return;
      }

      this._ttsPlaying = true;
      this._ttsStartedAt = Date.now();
      console.log(`[Pipeline] TTS (${this._ttsProvider}): "${text.slice(0, 60)}..."`);

      if (this._ttsProvider === "elevenlabs" && this._elKey) {
        // Engine fallback: if ElevenLabs first-byte exceeds 1.5s, fall back
        // to Deepgram for this utterance so the caller doesn't hear silence.
        //
        // CRITICAL: fallback must only fire if ElevenLabs has NOT produced a
        // first byte yet. If it's already streaming, we stay with it — long
        // utterances (>5s) are normal and do not warrant switching engines
        // mid-sentence. Switching mid-utterance causes two TTS streams to
        // pump frames into the same Twilio Media Stream, which the caller
        // hears as garbled "breakup" (British ↔ American voice interleave).
        const firstByteTimeout = 5000; // ms to wait for ElevenLabs first byte before giving up
        const elState = { firstByteAt: null };
        const onElFirstByte = () => { if (!elState.firstByteAt) elState.firstByteAt = Date.now(); };
        const raceFallback = async () => {
          return new Promise((resolve, reject) => {
            let settled = false;
            const timer = setTimeout(() => {
              if (settled) return;
              if (elState.firstByteAt) {
                // ElevenLabs already streaming; timer is irrelevant, stay.
                return;
              }
              settled = true;
              controller.abort(); // stop the dead ElevenLabs attempt
              console.warn(`[Pipeline] ElevenLabs no first-byte within ${firstByteTimeout}ms — falling back to Deepgram`);
              const dgController = new AbortController();
              this._ttsAbort = dgController;
              this._speakDeepgram(text, dgController).then(resolve).catch(reject);
            }, firstByteTimeout);
            this._speakElevenLabs(text, controller, onElFirstByte)
              .then((v) => { if (!settled) { settled = true; clearTimeout(timer); resolve(v); } })
              .catch((e) => {
                if (!settled) {
                  settled = true;
                  clearTimeout(timer);
                  const isAbort = e?.name === "AbortError" || /aborted/i.test(e?.message || "") || controller.signal.aborted;
                  if (isAbort) {
                    console.log(`[Pipeline] ElevenLabs aborted (intentional) — NOT falling back`);
                    resolve();
                    return;
                  }
                  console.warn(`[Pipeline] ElevenLabs error — falling back to Deepgram:`, e.message);
                  const dgController = new AbortController();
                  this._ttsAbort = dgController;
                  this._speakDeepgram(text, dgController).then(resolve).catch(reject);
                }
              });
          });
        };
        await raceFallback();
      } else if (this._ttsProvider === "cartesia" && this._cartesiaKey) {
        await this._speakCartesia(text, controller);
      } else if (this._ttsProvider === "inworld" && this._inworldKey) {
        await this._speakInworld(text, controller);
      } else if (this._ttsProvider === "openai" && this._openaiKey) {
        await this._speakOpenAI(text, controller);
      } else {
        await this._speakDeepgram(text, controller);
      }

      this._ttsPlaying = false;
    } catch (err) {
      if (err.name === "AbortError") {
        this._ttsQueue = [];
      } else {
        console.error("[Pipeline] TTS error:", err.message);
      }
      this._ttsPlaying = false;
    }
  }

  _closeTTS() {
    this._ttsQueue = [];
    if (this._ttsAbort) {
      this._ttsAbort.abort();
      this._ttsAbort = null;
    }
    this._ttsPlaying = false;
    this._ttsPending = [];
    this._speechRunStartedAt = null;
  }

  // Deepgram Aura TTS — returns ulaw directly
  async _speakDeepgram(text, controller) {
    const voice = this._voice || "aura-luna-en";
    const url = this._dgUrl(voice);
    const res = await fetch(url, {
      method: "POST",
      headers: {
        Authorization: `Token ${this._dgKey}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ text }),
      signal: controller.signal,
    });

    if (!res.ok) {
      const errBody = await res.text();
      console.error(`[Pipeline] Deepgram TTS error ${res.status}:`, errBody);
      return;
    }

    await this._streamAudioResponse(res.body, controller, false);
  }

  // OpenAI TTS — returns PCM, needs ulaw conversion
  async _speakOpenAI(text, controller) {
    const res = await fetch(OPENAI_TTS_URL, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${this._openaiKey}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        model: "tts-1",
        input: text,
        voice: this._openaiTtsVoice || "nova",
        response_format: "pcm",
        speed: 1.0,
      }),
      signal: controller.signal,
    });

    if (!res.ok) {
      const errBody = await res.text();
      console.error(`[Pipeline] OpenAI TTS error ${res.status}:`, errBody);
      return;
    }

    await this._streamAudioResponse(res.body, controller, true);
  }

  // ElevenLabs TTS — output format follows the transport: pcm_16000 (raw L16)
  // on FreeSWITCH, ulaw_8000 on Twilio. Stream paced frames straight out.
  // onFirstByte: optional callback invoked the moment the first audio byte
  // arrives (used by _speakSentence to decide whether to cancel the fallback
  // timer — if ElevenLabs is already producing, we must NOT start Deepgram
  // in parallel or the two streams will interleave and sound garbled).
  async _speakElevenLabs(text, controller, onFirstByte) {
    const looksLike11LabsId = /^[A-Za-z0-9]{20}$/.test(this._voice || "");
    const voiceId = this._elevenlabsVoiceId
      || (looksLike11LabsId ? this._voice : "Xb7hH8MSUJpSbSDYk0k2");
    const modelId = this._elevenlabsModelId || "eleven_multilingual_v2";

    // Output format MUST match the transport: FreeSWITCH plays raw L16 PCM at
    // the pipeline out-rate (pcm_16000); Twilio takes native µ-law 8k. Feeding
    // µ-law into the FS L16 playout (or vice-versa) = garbled noise.
    const isL16 = this._audioEncoding === "linear16";
    const outRate = this._audioOutSampleRate || 16000;
    const outputFormat = isL16 ? `pcm_${outRate}` : "ulaw_8000";
    const url = `https://api.elevenlabs.io/v1/text-to-speech/${encodeURIComponent(voiceId)}/stream?output_format=${outputFormat}`;

    const startMs = Date.now();
    const res = await fetch(url, {
      method: "POST",
      headers: {
        "xi-api-key": this._elKey,
        "Content-Type": "application/json",
        "Accept": isL16 ? "audio/pcm" : "audio/basic",
      },
      body: JSON.stringify({
        text,
        model_id: modelId,
        language_code: "en",
        voice_settings: {
          stability: 0.75,
          similarity_boost: 0.75,
          style: 0,
          use_speaker_boost: true,
          ...(this._elevenlabsSpeed ? { speed: Number(this._elevenlabsSpeed) } : {}),
        },
      }),
      signal: controller.signal,
    });

    if (!res.ok) {
      const errBody = await res.text();
      console.error(`[Pipeline] ElevenLabs TTS error ${res.status}:`, errBody);
      return;
    }

    console.log(`[Pipeline] ElevenLabs first-byte ${Date.now() - startMs}ms, voice=${voiceId}`);

    // Frame size matches the output format: L16 → 640B = 20ms @16k (2B/sample),
    // µ-law → 160B = 20ms @8k. First PREBUFFER_FRAMES ship immediately to seed
    // the jitter buffer; the remainder is paced at ~20ms each.
    const FRAME_DURATION_MS = 20;
    const FRAME_SIZE = isL16 ? Math.round((outRate / 1000) * FRAME_DURATION_MS * 2) : 160;
    const PREBUFFER_FRAMES = 4; // ~80ms head-start (DIAG below logs underrun stalls)
    const reader = res.body.getReader();
    let leftover = Buffer.alloc(0);
    let framesSent = 0;
    let nextFrameTime = 0;
    // DIAG instrumentation — remove after root-cause identified.
    const chunkDts = [];
    let lastChunkAt = startMs;
    let stalls = 0;
    let maxLag = 0;

    const pacedSend = async (frameBuf) => {
      if (framesSent < PREBUFFER_FRAMES) {
        if (controller.signal.aborted) return false;
        this._onAudio(frameBuf.toString("base64"));
        framesSent++;
        if (framesSent === PREBUFFER_FRAMES) nextFrameTime = Date.now() + FRAME_DURATION_MS;
        return true;
      }
      const now = Date.now();
      const lag = now - nextFrameTime; // positive = late, buffer starved
      if (lag > maxLag) maxLag = lag;
      if (lag > FRAME_DURATION_MS * 2) stalls++; // >40ms late = audible gap
      const wait = nextFrameTime - now;
      if (wait > 0) await new Promise(r => setTimeout(r, wait));
      if (controller.signal.aborted) return false;
      this._onAudio(frameBuf.toString("base64"));
      framesSent++;
      nextFrameTime = Math.max(now, nextFrameTime) + FRAME_DURATION_MS;
      return true;
    };

    while (true) {
      const { done, value } = await reader.read();
      if (done || this._closed) break;
      if (controller.signal.aborted) break;

      // DIAG: record inter-chunk arrival delta
      const arrivedAt = Date.now();
      chunkDts.push(arrivedAt - lastChunkAt);
      lastChunkAt = arrivedAt;

      // First audio byte — notify race so it won't switch to Deepgram.
      if (chunkDts.length === 1 && typeof onFirstByte === "function") {
        try { onFirstByte(); } catch {}
      }

      let buf = Buffer.concat([leftover, Buffer.from(value)]);
      let offset = 0;
      while (offset + FRAME_SIZE <= buf.length) {
        const frame = buf.subarray(offset, offset + FRAME_SIZE);
        const ok = await pacedSend(frame);
        if (!ok) break;
        offset += FRAME_SIZE;
      }
      leftover = buf.subarray(offset);
      if (controller.signal.aborted) break;
    }

    // Flush any remaining frame-sized chunk
    if (leftover.length >= FRAME_SIZE && !controller.signal.aborted) {
      await pacedSend(leftover.subarray(0, FRAME_SIZE));
    }

    const avgDt = chunkDts.length ? Math.round(chunkDts.reduce((a,b)=>a+b,0)/chunkDts.length) : 0;
    const maxDt = chunkDts.length ? Math.max(...chunkDts) : 0;
    const p95Dt = chunkDts.length ? [...chunkDts].sort((a,b)=>a-b)[Math.floor(chunkDts.length*0.95)] : 0;
    console.log(`[Pipeline] ElevenLabs done: ${framesSent} frames, ${Date.now() - startMs}ms total | DIAG chunks=${chunkDts.length} avgDt=${avgDt}ms p95Dt=${p95Dt}ms maxDt=${maxDt}ms stalls=${stalls} maxLag=${maxLag}ms`);
  }

  // Shared streaming — reads response body and sends audio frames
  // First PREBUFFER_FRAMES (200ms) ship immediately; rest paced at 20ms/frame.
  // Prevents tonal artifacts (buffer overrun) and "blank between" silence
  // (underrun when interrupts fire mid-stream).
  async _streamAudioResponse(body, controller, needsUlawConvert) {
    const FRAME_DURATION_MS = 20;
    // Frame size = sampleRate × frameMs × bytesPerSample.
    // µ-law 8k → 160 (Twilio). linear16 16k → 640 (FreeSWITCH).
    // needsUlawConvert means output is µ-law regardless of input encoding.
    const _bytesPerSample = (!needsUlawConvert && this._audioEncoding === "linear16") ? 2 : 1;
    const _sr = needsUlawConvert ? 8000 : this._audioOutSampleRate;
    const FRAME_SIZE = Math.round((_sr / 1000) * FRAME_DURATION_MS * _bytesPerSample);
    const PREBUFFER_FRAMES = 8; // 160ms head-start (Tier-1: 4→8 smooths cold-start jitter on high-RTT paths)
    const reader = body.getReader();
    let leftover = Buffer.alloc(0);
    let emittedFrames = 0;
    let nextFrameTime = 0;

    const pacedEmit = async (b64) => {
      if (emittedFrames < PREBUFFER_FRAMES) {
        if (controller.signal.aborted || this._closed) return false;
        this._onAudio(b64);
        emittedFrames++;
        if (emittedFrames === PREBUFFER_FRAMES) nextFrameTime = Date.now() + FRAME_DURATION_MS;
        return true;
      }
      const now = Date.now();
      const wait = nextFrameTime - now;
      if (wait > 0) await new Promise(r => setTimeout(r, wait));
      if (controller.signal.aborted || this._closed) return false;
      this._onAudio(b64);
      emittedFrames++;
      nextFrameTime = Math.max(now, nextFrameTime) + FRAME_DURATION_MS;
      return true;
    };

    while (true) {
      const { done, value } = await reader.read();
      if (done || this._closed) break;
      if (controller.signal.aborted) break;

      let buf = Buffer.concat([leftover, Buffer.from(value)]);

      if (needsUlawConvert) {
        // OpenAI returns 24kHz 16-bit LE PCM — downsample to 8kHz then convert to ulaw
        // Each sample is 2 bytes, downsample 3:1
        const sampleSize = 2;
        const ratio = 3; // 24000 / 8000
        const bytesPerOutputSample = sampleSize; // 2 bytes per PCM sample
        const inputFrameBytes = FRAME_SIZE * ratio * sampleSize; // input bytes needed for one output frame
        let offset = 0;

        while (offset + inputFrameBytes <= buf.length) {
          // Downsample: pick every 3rd sample
          const pcm8k = Buffer.alloc(FRAME_SIZE * sampleSize);
          for (let i = 0; i < FRAME_SIZE; i++) {
            const srcOffset = offset + (i * ratio * sampleSize);
            pcm8k.writeInt16LE(buf.readInt16LE(srcOffset), i * sampleSize);
          }
          const ulawFrame = this._pcmToUlaw(pcm8k);
          const ok = await pacedEmit(ulawFrame.toString("base64"));
          if (!ok) break;
          offset += inputFrameBytes;
        }
        leftover = buf.subarray(offset);
      } else {
        // Already ulaw (Deepgram / ElevenLabs ulaw_8000) — stream paced frames
        let offset = 0;
        while (offset + FRAME_SIZE <= buf.length) {
          const frame = buf.subarray(offset, offset + FRAME_SIZE);
          const ok = await pacedEmit(frame.toString("base64"));
          if (!ok) break;
          offset += FRAME_SIZE;
        }
        leftover = buf.subarray(offset);
      }
      if (controller.signal.aborted) break;
    }

    // Flush remaining
    if (leftover.length > 0 && !controller.signal.aborted) {
      if (needsUlawConvert && leftover.length >= 6) {
        const samples = Math.floor(leftover.length / 6);
        const pcm8k = Buffer.alloc(samples * 2);
        for (let i = 0; i < samples; i++) {
          pcm8k.writeInt16LE(leftover.readInt16LE(i * 6), i * 2);
        }
        const ulawFrame = this._pcmToUlaw(pcm8k);
        await pacedEmit(ulawFrame.toString("base64"));
      } else if (!needsUlawConvert) {
        await pacedEmit(leftover.toString("base64"));
      }
    }
  }
}

export default PipelineSession;
