- A message line begins with its author: `Ann: [<time> id=N] [#stream > topic]
  text`, where unreleased builds had `[<time> id=N] [#stream > topic] Ann: text`.
  agent-framework puts `Ann: ` before a channel message that doesn't begin
  with it, so agents read the name twice in every live message. Live, pushed,
  catch-up and history lines all change. `(mention)` now stands between the
  two brackets. `[edited]`, `[moved]`, `[deleted]` and `[reaction]` come right
  after the author: `Ann: [edited] [<time> id=N] …`, `Ann: [reaction] reacted
  :eyes: on …`. A `[` in an author's name is written `\[`, so a name can't
  pass for a header in this server's line.
- The `<system>` note on how to reply to a new direct message now comes after
  the message, not before it. It names the sender by user id only, since a
  sender could choose a name that reads as a different reply instruction.
