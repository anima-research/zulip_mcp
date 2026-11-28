- On a closed channel, an edit that makes another user's stream message
  newly mention the bot, or newly quote-reply to it, now reaches the host
  as the message itself when the server's records don't show that the host
  has the message. The push has the message's own id, its text with
  "(edited)", and the addressing tag and sender's kind that a message
  carries, with no `chat:edited`. Before, it came as an `[edited]` line,
  which a host takes for a note about a message that it has, and here the
  records show none. When the host accepts the push, it sets the topic a
  plain answer goes to, unless a message with a higher id there set it
  first. An edit of a message that the records show as accepted, of a held
  one, of one the adapter doesn't remember from before the edit, or one
  that also moves the message to another stream still comes as an
  `[edited]` line. The push moves no watermark, so a later catch-up can
  offer the message again. On Zulip 12.4, a bot that isn't subscribed to
  the stream gets no such edit, so there nothing comes.
