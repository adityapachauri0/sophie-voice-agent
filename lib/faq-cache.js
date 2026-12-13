/**
 * FAQ Cache — instant answers to common questions, bypassing the LLM entirely
 * (zero LLM latency, zero tokens, and the answer is exactly the approved wording).
 *
 * FAQs load from FAQ_FILE (default: examples/dental-receptionist/faqs.json):
 *   [{ "keywords": ["hours", "open"], "question": "When are you open?", "answer": "..." }]
 * Learned/added FAQs persist to data/faq-custom.json.
 *
 * Exports: findAnswer, addFAQ, getFAQs, learnFromConversation
 */

import { readFileSync, writeFileSync, mkdirSync, existsSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

const CUSTOM_FAQ_PATH = resolve(__dirname, '..', 'data', 'faq-custom.json');
const MATCH_THRESHOLD = 0.50;
const LEARN_OVERLAP_THRESHOLD = 0.30;
const MIN_ANSWER_LENGTH = 30;

// ── Stop-words stripped during keyword extraction ────────────────────────────
const STOP_WORDS = new Set([
  'a', 'an', 'the', 'is', 'it', 'i', 'my', 'me', 'we', 'you', 'your',
  'do', 'does', 'did', 'will', 'would', 'can', 'could', 'should',
  'am', 'are', 'was', 'were', 'be', 'been', 'being',
  'have', 'has', 'had', 'having',
  'this', 'that', 'these', 'those',
  'what', 'how', 'why', 'when', 'where', 'who', 'which',
  'if', 'of', 'to', 'for', 'on', 'in', 'at', 'by', 'with', 'from',
  'and', 'or', 'but', 'not', 'no', 'so', 'just', 'about',
  'there', 'here', 'any', 'some', 'all', 'more',
]);

// ── Base FAQ entries (loaded from FAQ_FILE) ─────────────────────────────────
const FAQ_FILE = process.env.FAQ_FILE
  ? resolve(process.env.FAQ_FILE)
  : resolve(__dirname, '..', 'examples', 'dental-receptionist', 'faqs.json');
const HARDCODED_FAQS = (() => {
  try {
    const parsed = JSON.parse(readFileSync(FAQ_FILE, 'utf-8'));
    return Array.isArray(parsed) ? parsed : [];
  } catch {
    console.warn(`[FAQ] could not load ${FAQ_FILE} - running without base FAQs`);
    return [];
  }
})();

// ── Runtime state ────────────────────────────────────────────────────────────
let customFAQs = [];

/**
 * Load custom FAQs from disk on startup.
 */
function loadCustomFAQs() {
  try {
    if (existsSync(CUSTOM_FAQ_PATH)) {
      const raw = readFileSync(CUSTOM_FAQ_PATH, 'utf-8');
      const parsed = JSON.parse(raw);
      if (Array.isArray(parsed)) {
        customFAQs = parsed;
      }
    }
  } catch {
    // Corrupt or missing file — start fresh
    customFAQs = [];
  }
}

/**
 * Persist custom FAQs to disk.
 */
function saveCustomFAQs() {
  try {
    const dir = dirname(CUSTOM_FAQ_PATH);
    if (!existsSync(dir)) {
      mkdirSync(dir, { recursive: true });
    }
    writeFileSync(CUSTOM_FAQ_PATH, JSON.stringify(customFAQs, null, 2), 'utf-8');
  } catch (err) {
    console.error('[faq-cache] Failed to save custom FAQs:', err.message);
  }
}

// Load on module init
loadCustomFAQs();

// ── Text helpers ─────────────────────────────────────────────────────────────

/**
 * Normalize text: lowercase, strip punctuation, split into words.
 */
function normalize(text) {
  return text
    .toLowerCase()
    .replace(/[''`]/g, '')            // remove apostrophes
    .replace(/[^a-z0-9\s-]/g, ' ')   // punctuation → space
    .replace(/\s+/g, ' ')
    .trim();
}

/**
 * Extract meaningful keywords from text (strips stop-words).
 */
function extractKeywords(text) {
  const words = normalize(text).split(' ');
  return words.filter((w) => w.length > 1 && !STOP_WORDS.has(w));
}

/**
 * Score how well `inputKeywords` match an FAQ entry's keywords.
 * Returns a value between 0 and 1.
 */
function scoreMatch(inputKeywords, faqKeywords) {
  if (inputKeywords.length === 0) return 0;

  const faqSet = new Set(faqKeywords);
  let hits = 0;

  for (const word of inputKeywords) {
    if (faqSet.has(word)) {
      hits++;
      continue;
    }
    // Partial / substring matching for compound words
    for (const fk of faqSet) {
      if (fk.includes(word) || word.includes(fk)) {
        hits += 0.7;
        break;
      }
    }
  }

  return hits / inputKeywords.length;
}

// ── Public API ───────────────────────────────────────────────────────────────

/**
 * Find the best matching FAQ answer for a user's text input.
 *
 * @param {string} userText — the user's question or statement
 * @returns {{ matched: boolean, answer?: string, question?: string }}
 */
export function findAnswer(userText) {
  if (!userText || typeof userText !== 'string') {
    return { matched: false };
  }

  const inputKeywords = extractKeywords(userText);
  if (inputKeywords.length === 0) {
    return { matched: false };
  }

  const allFAQs = [...HARDCODED_FAQS, ...customFAQs];

  let bestScore = 0;
  let bestEntry = null;

  for (const entry of allFAQs) {
    const score = scoreMatch(inputKeywords, entry.keywords);
    if (score > bestScore) {
      bestScore = score;
      bestEntry = entry;
    }
  }

  if (bestScore >= MATCH_THRESHOLD && bestEntry) {
    return {
      matched: true,
      answer: bestEntry.answer,
      question: bestEntry.question,
    };
  }

  return { matched: false };
}

/**
 * Add a new FAQ entry at runtime and persist it.
 *
 * @param {string[]} keywords — list of keywords to match against
 * @param {string} answer — the answer text
 * @param {string} [question] — optional canonical question text
 * @param {string} [source='manual'] — origin of this entry
 */
export function addFAQ(keywords, answer, question = '', source = 'manual') {
  const entry = {
    keywords: keywords.map((k) => k.toLowerCase().trim()).filter(Boolean),
    answer,
    question: question || keywords.join(' ') + '?',
    source,
  };

  customFAQs.push(entry);
  saveCustomFAQs();
  return entry;
}

/**
 * Return all FAQ entries (hardcoded + custom).
 */
export function getFAQs() {
  return [...HARDCODED_FAQS, ...customFAQs];
}

/**
 * Attempt to learn a new FAQ from a conversation exchange.
 *
 * Only stores the pair if:
 * - The user text looks like a question
 * - The agent response is substantive (>30 chars)
 * - No existing FAQ already covers this question well (score < 30%)
 *
 * @param {string} userText — what the user said
 * @param {string} agentResponse — what the agent replied
 * @returns {{ learned: boolean, entry?: object }}
 */
export function learnFromConversation(userText, agentResponse) {
  if (!userText || !agentResponse) {
    return { learned: false };
  }

  // Check if the user text looks like a question
  const trimmed = userText.trim();
  const isQuestion =
    trimmed.endsWith('?') ||
    /^(what|how|why|when|can|do|is|will|does)\b/i.test(trimmed);

  if (!isQuestion) {
    return { learned: false };
  }

  // Check the agent response is substantive
  if (agentResponse.trim().length < MIN_ANSWER_LENGTH) {
    return { learned: false };
  }

  // Extract keywords from the question
  const inputKeywords = extractKeywords(userText);
  if (inputKeywords.length === 0) {
    return { learned: false };
  }

  // Check overlap with existing FAQs
  const allFAQs = [...HARDCODED_FAQS, ...customFAQs];
  for (const entry of allFAQs) {
    const score = scoreMatch(inputKeywords, entry.keywords);
    if (score >= LEARN_OVERLAP_THRESHOLD) {
      // Already covered
      return { learned: false };
    }
  }

  // Store as a learned entry
  const entry = addFAQ(inputKeywords, agentResponse.trim(), trimmed, 'learned');
  return { learned: true, entry };
}
