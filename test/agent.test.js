import { test } from "node:test";
import assert from "node:assert/strict";

process.env.TTS_SPELL_OUT = "GDPR,NHS";
process.env.TTS_REPLACEMENTS = JSON.stringify({ "\\bSmile-?Co\\b": "Smile Co" });

const { createSophieHandler } = await import("../lib/agent-adapter.js");
const { buildSystemPrompt, CACHE_BREAK } = await import("../lib/prompt.js");
const { spellAbbrevForTTS, normalizeBrandForTTS } = await import("../lib/pipeline.js");

const collect = async (it) => { let s = ""; for await (const c of it) s += c; return s; };

function fakeLLM(replies) {
  const calls = [];
  const fn = async function* ({ system, messages }) {
    calls.push({ system, messages: structuredClone(messages) });
    for (const word of (replies.shift() || "").split(/(?<= )/)) yield word;
  };
  fn.calls = calls;
  return fn;
}

test("unattached adapter falls back to the legacy shim", () => {
  const h = createSophieHandler({});
  assert.equal(h.usingV2, false);
});

test("greeting then a reply, with history kept in Anthropic message order", async () => {
  const llm = fakeLLM(["Hello, Larkspur Dental, Sophie speaking. ", "Of course, what day suits you? "]);
  const a = createSophieHandler({ streamCompletion: llm, systemPrompt: "persona", direction: "inbound" });
  assert.equal(a.usingV2, true);
  assert.match(await collect(a.firstTurn()), /Larkspur Dental/);
  assert.match(await collect(a.onCallerUtterance("I'd like to book a check-up")), /what day/);
  assert.deepEqual(a.history.map((m) => m.role), ["user", "assistant", "user", "assistant"]);
  assert.equal(llm.calls[1].system, "persona");
});

test("two caller turns in a row are merged into one user message", async () => {
  const llm = fakeLLM(["Hi. ", "Sure. "]);
  const a = createSophieHandler({ streamCompletion: llm, systemPrompt: "p" });
  await collect(a.firstTurn());
  a.history.push({ role: "user", content: "hello?" });
  await collect(a.onCallerUtterance("are you there"));
  const users = a.history.filter((m) => m.role === "user");
  assert.equal(users.at(-1).content, "hello? are you there");
});

test("FAQ questions are answered instantly without calling the LLM", async () => {
  const llm = fakeLLM(["Hi. "]);
  const a = createSophieHandler({ streamCompletion: llm, systemPrompt: "p" });
  await collect(a.firstTurn());
  const reply = await collect(a.onCallerUtterance("what are your opening hours"));
  assert.match(reply, /Monday to Thursday/);
  assert.equal(llm.calls.length, 1);   // only the greeting hit the LLM
});

test("end_call makes the agent terminal", () => {
  const a = createSophieHandler({ streamCompletion: fakeLLM([]), systemPrompt: "p" });
  assert.equal(a.isTerminal(), false);
  a.onToolResult("end_call", { ok: true });
  assert.equal(a.isTerminal(), true);
});

test("barge-in trims the stored reply to what the caller actually heard", async () => {
  const a = createSophieHandler({ streamCompletion: fakeLLM(["Our hours are eight till six. We also open Saturdays. "]), systemPrompt: "p" });
  await collect(a.firstTurn());
  a.noteInterrupted({ text: "We also open Saturdays.", spokenText: "We also" });
  assert.equal(a.history.at(-1).content, "Our hours are eight till six. We also [interrupted by caller]");
});

test("system prompt splits stable persona from volatile context at the cache break", () => {
  const p = buildSystemPrompt("PERSONA", { timeZone: "Europe/London", callerName: "Sam" });
  const [stable, volatile] = p.split(CACHE_BREAK);
  assert.equal(stable, "PERSONA");
  assert.match(volatile, /Current date and time/);
  assert.match(volatile, /Sam/);
});

test("TTS pronunciation fixes are configurable", () => {
  assert.equal(spellAbbrevForTTS("Under GDPR and the NHS rules"), "Under G, D, P, R and the N, H, S rules");
  assert.equal(spellAbbrevForTTS("Gdpr nhs"), "Gdpr nhs");
  assert.equal(normalizeBrandForTTS("Welcome to Smile-Co"), "Welcome to Smile Co");
});
