/**
 * Message helpers. Kept separate from the type contracts so the runtime guard
 * can be imported by user callbacks without pulling in supervisor code.
 * @module messages
 */

import type { Message, RequestMessage } from "./types";

/** True when the message arrived through `request()` and supports `ctx.reply`. */
export function isRequestMessage(message: Message): message is RequestMessage {
  return typeof message.id === "string" && message.id.length > 0;
}
