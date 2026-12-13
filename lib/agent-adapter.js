// ---------------------------------------------------------------------------
// Agent adapter: the "brain" plugged into lib/pipeline.js.
//
// The pipeline drives a per-call handler with this shape:
//   firstTurn()             -> async iterable of text chunks (the greeting)
//   onCallerUtterance(text) -> async iterable of text chunks (the reply)
//   onSilence(ms)           -> async iterable (optional nudge on dead air)
//   onToolResult(name, res) -> void
//   noteInterrupted(cut)    -> void (caller barged in; trim what they didn't hear)
//   isTerminal()            -> true once the call should end
//   usingV2: true           -> route through the pipeline's Anthropic path
//                              (streaming, prompt caching, tool loop)
//
// This file ships a prompt-driven agent: one system prompt, Claude decides
// what to say and when to call tools. For scripted flows (compliance wording,
// strict data capture) you can replace it with a state machine that emits
// deterministic lines per phase. The pipeline already supports per-phase tool
// lists and forced tool calls (PHASE_TOOLS / PHASE_TOOL_FORCE in pipeline.js).
// ---------------------------------------------------------------------------
import { findAnswer } from "./faq-cache.js";

export function createSophieHandler(callCtx = {}) {
  const stream = callCtx.streamCompletion;
  if (typeof stream !== "function" || !callCtx.systemPrompt) {
    // Not attached yet (constructor default) - pipeline uses its legacy path until setEngineContext().
    return {
      usingV2: false,
      campaignId: "default",
      firstTurn: () => empty(),
      onCallerUtterance: () => empty(),
      onSilence: () => empty(),
      onToolResult: () => {},
      snapshot: () => ({ legacy: true }),
      isTerminal: () => false,
    };
  }
  return new PromptAgent(callCtx);
}

class PromptAgent {
  constructor({ streamCompletion, systemPrompt, context, direction }) {
    this.usingV2 = true;
    this.campaignId = "prompt";
    this._stream = streamCompletion;
    this._system = systemPrompt;
    this._callerName = context && context !== "__inbound__" ? context : "";
    this._direction = direction || "inbound";
    this.history = [];
    this._terminal = false;
    this.lastUtterance = "";
  }

  async *_reply() {
    let said = "";
    try {
      for await (const chunk of this._stream({ system: this._system, messages: this.history })) {
        said += chunk;
        yield chunk;
      }
    } finally {
      // Also runs when a barge-in aborts the stream: keep whatever was generated
      // (noteInterrupted() then trims it to what was actually heard).
      if (said.trim()) this.history.push({ role: "assistant", content: said.trim() });
      if (this._pendingCut) { const c = this._pendingCut; this._pendingCut = null; this.noteInterrupted(c); }
    }
  }

  _pushUser(text) {
    const last = this.history[this.history.length - 1];
    if (last && last.role === "user") last.content += " " + text;   // caller spoke twice before we replied
    else this.history.push({ role: "user", content: text });
  }

  async *firstTurn() {
    const cue = this._direction === "outbound" && this._callerName
      ? `[The call has just connected. Greet ${this._callerName} for the time of day and confirm you are speaking with them.]`
      : "[The call has just connected. Greet the caller with your opening line, briefly.]";
    this.history.push({ role: "user", content: cue });
    yield* this._reply();
  }

  async *onCallerUtterance(text) {
    this.lastUtterance = text;
    this._pushUser(text);
    // Instant FAQ answer: approved wording, no LLM round-trip.
    const faq = findAnswer(text);
    if (faq.matched) {
      console.log(`[agent] FAQ hit: "${faq.question}"`);
      this.history.push({ role: "assistant", content: faq.answer });
      yield faq.answer;
      return;
    }
    yield* this._reply();
  }

  async *onSilence() { /* the pipeline's dead-air handling covers this */ }

  onToolResult(name) {
    if (name === "end_call") this._terminal = true;
  }

  noteInterrupted(cut) {
    // Keep the transcript honest: the model should only "remember" what the caller actually heard.
    if (!cut) return;
    const last = this.history[this.history.length - 1];
    if (!last || last.role !== "assistant") { this._pendingCut = cut; return; }   // reply still streaming
    const heard = cut.spokenText || "";
    const at = cut.text ? last.content.indexOf(cut.text) : -1;
    if (at >= 0) last.content = (last.content.slice(0, at) + heard).trim() + " [interrupted by caller]";
  }

  isTerminal() { return this._terminal; }

  snapshot() { return { mode: "prompt", turns: this.history.length, terminal: this._terminal }; }
}

async function* empty() {}
