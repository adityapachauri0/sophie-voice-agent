# Sophie: a low-latency phone voice agent on Claude

<a href="https://builtbyindies.com/products/sophie-voice-agent?utm_source=badge&utm_medium=embed&utm_campaign=live" target="_blank"><img src="https://builtbyindies.com/badge/46b4543c-5c18-4ab6-966d-62486abfa997.svg" alt="BuiltByIndies" height="60" /></a>

Sophie answers real phone calls. Twilio streams the call audio, Deepgram transcribes it live, Claude decides what to say (and when to call tools), and Deepgram's voice speaks the reply back down the line while Claude is still generating it.

Getting a voice agent to work in a demo is easy. Getting one to feel natural on a real phone line is the hard part, and that's what this project is about:

- **Latency.** Streaming at every stage: interim STT, streamed LLM tokens, sentence-by-sentence TTS. The first sentence of a turn is flushed immediately. Endpointing is tuned (375 ms), and the TTS pre-buffer is small.
- **Prompt caching.** The system prompt is split into a stable prefix (persona, rules, FAQ) with an Anthropic `cache_control` breakpoint, and a volatile tail (time, caller context). From turn 2 on, the prefix is read from cache.
- **Barge-in.** Callers can interrupt mid-sentence. The agent stops at once (Twilio `clear`), and the transcript is trimmed to what the caller actually *heard*, so the model doesn't "remember" saying things it never said.
- **Noise and echo.** An energy gate on barge-ins, a confidence threshold, noise-fragment filtering ("hello?", "hmm?" while the agent is talking), backchannel detection ("yeah", "mm") so they don't trigger replies, and an echo guard that drops transcripts of the agent's own voice reflected back on long-haul lines.
- **No dead air.** STT-stall recovery, dead-air handling, and recovery when the caller repeats a question the agent is already answering.
- **Ending a call.** `end_call` waits until the goodbye has finished playing before hanging up.
- **Instant FAQs.** Known questions are answered from a keyword-matched FAQ file with approved wording and no LLM round-trip.
- **Model routing.** A fast model (Haiku) for the first minute of the call, then a more reliable model (Sonnet) for the rest. Both models and the switch time are configurable.
- **Several voices.** Deepgram Aura by default, plus ElevenLabs, OpenAI, Cartesia and Inworld TTS paths.
- **Secure by default.** Twilio webhook signatures are verified, and the media WebSocket only accepts a stream carrying a one-time token issued in the call's TwiML.

The pipeline was extracted from an agent that has handled live production calls. The demo here is a fictional dental-practice receptionist.

## Quick start

You need Node 20+, a Twilio phone number, a Deepgram API key and an Anthropic API key.

```bash
npm install
cp .env.example .env        # fill in the keys and PUBLIC_URL
npm start
```

Expose the server over HTTPS (a domain, or `ngrok http 5050` for testing), then set your Twilio number's **"A call comes in"** webhook to `https://<PUBLIC_URL>/incoming-call` (HTTP POST). Call the number.

```bash
npm test     # adapter, prompt-cache split, pronunciation helpers; no keys needed
```

## Make it yours

| file | what it is |
|---|---|
| `examples/dental-receptionist/persona.md` | the agent's instructions: who it is, how it speaks, what it may and may not do |
| `examples/dental-receptionist/faqs.json` | instant answers, as `{keywords, question, answer}` |
| `config.js` | the tools Claude can call |
| `server.js` (`toolRouter`) | what those tools actually do. The demo logs them; connect your booking system, CRM or email here |

Point `PERSONA_FILE` and `FAQ_FILE` at your own files. Useful knobs in `.env`: `TTS_VOICE`, `STT_LANGUAGE`, `DEEPGRAM_KEYWORDS` (boost domain words), `TTS_SPELL_OUT` (read abbreviations letter by letter), `TTS_REPLACEMENTS` (fix brand names the voice mangles) and `BARGE_RMS_GATE`.

## Architecture

```
caller ⇄ Twilio ── μ-law 8 kHz over WebSocket ──▶ server.js
                                                   │
                                     lib/pipeline.js (PipelineSession)
            ┌──────────────────────────────────────┼──────────────────────────────┐
   Deepgram STT (streaming)           lib/agent-adapter.js (the "brain")     Deepgram TTS
   interim + final, VAD,              Claude via Anthropic Messages API,     sentence-streamed,
   endpointing, confidence            streaming + tool loop + prompt         μ-law back to Twilio,
                                      caching; FAQ short-circuit             cleared on barge-in
```

`lib/agent-adapter.js` is the swap point. The included **prompt agent** lets Claude drive the conversation from one system prompt. For tightly scripted calls (compliance wording, strict data capture), plug in a state machine that emits fixed lines per phase. The pipeline already supports per-phase tool lists and forced tool calls (`PHASE_TOOLS` and `PHASE_TOOL_FORCE`).

## Responsible use

- Tell callers they're speaking with an AI if they ask, and follow your local rules on call recording and data protection. The demo persona does the former, and the server doesn't store transcripts unless you add that.
- This project is built for **inbound** calls and appointment-style conversations. Automated outbound calling is heavily regulated (TCPA in the US; PECR and Ofcom rules in the UK). Don't use it to cold-call.

## Status

v0.1. Planned next: a pluggable state-machine example, a call-recording and transcript store with retention controls, an eval harness that replays recorded calls, and more examples (clinic triage, restaurant bookings).

## Maintainer

Built and maintained by [Click2Leads](https://click2leads.co.uk), a UK lead generation and performance marketing company.

## License

MIT
