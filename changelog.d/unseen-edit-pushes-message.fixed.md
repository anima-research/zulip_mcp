- On a closed channel, an edit can make a stream message newly mention the
  bot, or newly quote-reply to it. If the server's records don't show that
  the host has the message, the host now gets the message itself. The push
  has the message's own id, its text with "(edited)", and the edit's time.
  It carries no attachment. Its tags are a message's addressing tag and
  the sender's kind, and it has no `chat:edited`. Before, the edit came as
  an `[edited]` line. A host takes such a line as a note about a message
  it already has. Here the records showed no such message. When the host
  accepts the push, the message's topic becomes the topic of a plain
  answer. A message with a higher id keeps the topic if it set it first.
  The push moves no watermark, so a later catch-up can offer the message
  again. On Zulip 12.4, when the bot isn't subscribed to the stream,
  nothing comes. Some edits still come as an `[edited]` line. These are
  edits:
  - of a message that the records show as accepted or held;
  - of a message that the adapter doesn't remember;
  - of the bot's own message;
  - that move the message to another stream.
