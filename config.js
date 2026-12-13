// Tools the agent can call. OpenAI-style definitions; lib/pipeline.js converts
// them to Anthropic's tool schema. Implementations live in server.js (toolRouter).
export const TOOL_DEFINITIONS = [
  {
    type: "function",
    name: "save_caller_details",
    description:
      "Save details the caller has given you (name, phone number, reason for calling). Call it as soon as you have them; you can call it again to add more.",
    parameters: {
      type: "object",
      properties: {
        name: { type: "string", description: "Caller's full name" },
        phone: { type: "string", description: "Best number to reach them" },
        reason: { type: "string", description: "Short reason for the call" },
      },
      required: [],
    },
  },
  {
    type: "function",
    name: "book_appointment",
    description:
      "Request an appointment slot for the caller. Only call this after the caller has agreed to a day and time and you have their name and phone number.",
    parameters: {
      type: "object",
      properties: {
        name: { type: "string" },
        phone: { type: "string" },
        service: { type: "string", description: "What the appointment is for, e.g. 'check-up', 'emergency'" },
        preferred_time: { type: "string", description: "Day and time the caller agreed to, in their words" },
      },
      required: ["name", "phone", "preferred_time"],
    },
  },
  {
    type: "function",
    name: "take_message",
    description: "Take a message for the team when you cannot help directly.",
    parameters: {
      type: "object",
      properties: {
        name: { type: "string" },
        phone: { type: "string" },
        message: { type: "string" },
      },
      required: ["message"],
    },
  },
  {
    type: "function",
    name: "end_call",
    description:
      "End the phone call. Say your goodbye FIRST, then call this. The line stays open until your goodbye has finished playing.",
    parameters: {
      type: "object",
      properties: { reason: { type: "string", description: "Why the call is ending, e.g. 'booked', 'caller finished'" } },
      required: [],
    },
  },
];
