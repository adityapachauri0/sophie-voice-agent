// ---------------------------------------------------------------------------
// System prompt assembly with a prompt-cache split.
//
// Everything BEFORE CACHE_BREAK is the stable prefix (persona, rules, FAQs) and
// gets an Anthropic `cache_control` breakpoint in lib/pipeline.js, so from the
// second turn on it is read from cache instead of re-processed. That cuts
// input latency on every later turn, which matters on a phone line.
// Everything AFTER it is volatile (time of day, caller context) and is sent
// fresh each turn.
// ---------------------------------------------------------------------------
import { readFileSync } from "node:fs";

export const CACHE_BREAK = "\n\n<<<CACHE_BREAK>>>\n\n";

export function loadPersona(path) {
  return readFileSync(path, "utf-8").trim();
}

function partOfDay(date, timeZone) {
  const hour = Number(new Intl.DateTimeFormat("en-GB", { hour: "numeric", hourCycle: "h23", timeZone }).format(date));
  return hour < 12 ? "morning" : hour < 18 ? "afternoon" : "evening";
}

/**
 * @param {string} persona   the agent's instructions (stable)
 * @param {object} ctx
 * @param {string} [ctx.timeZone]   IANA zone of the business, e.g. "Europe/London"
 * @param {string} [ctx.callerName] known caller name (outbound / returning caller)
 * @param {string} [ctx.extra]      any other per-call facts
 */
export function buildSystemPrompt(persona, { timeZone = "Europe/London", callerName = "", extra = "" } = {}) {
  const now = new Date();
  const when = new Intl.DateTimeFormat("en-GB", { dateStyle: "full", timeStyle: "short", timeZone }).format(now);
  const volatile = [
    `Current date and time: ${when} (${partOfDay(now, timeZone)}).`,
    callerName ? `The caller's name is ${callerName}.` : "The caller's name is not known yet.",
    extra,
  ].filter(Boolean).join("\n");
  return persona + CACHE_BREAK + volatile;
}
