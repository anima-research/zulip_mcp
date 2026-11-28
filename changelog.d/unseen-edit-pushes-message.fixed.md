- On a closed channel, an edit that makes another user's stream message
  newly mention the bot, or newly quote-reply to it, now reaches the host as
  the message itself when the server's records don't show that the host has
  the message. The push has the message's own id, its text with "(edited)",
  and a message's tags, with no `chat:edited`. Before, it came as an
  `[edited]` line, which a host takes for a note about a message, and here
  the host had never had the message. When the host accepts the push, it sets
  the topic a plain answer goes to. An edit of a message the host accepted,
  of a held one, of one the adapter doesn't remember from before the edit, or
  one that also moves the message to another stream still comes as an
  `[edited]` line. The push moves no watermark, so a later catch-up can offer
  the message again.
