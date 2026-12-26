- **Gate filters:** agent-framework's wake gate matches `match.filter`
  against the message text, which now starts with the
  `Author: [<time> id=N] [#stream > topic] ` head. A `^`-anchored pattern no
  longer matches the body, and a keyword that also appears in a stream,
  topic or author name matches every message there; anchor on the body
  after the head, or match on channel, scope or tags. A pattern written for
  an unreleased build, where the head ended with the author, changes from
  `\] [^:]*: pattern` to `\] pattern`. One for `[edited]`, `[moved]`,
  `[deleted]` or `[reaction]` at the start of the text needs the author
  before it.
- **connectome-host `frontdesk` deployments:** a frontdesk strategy that
  does not honour the `attributed` stamp renders its own provenance header
  as well, so the model reads two. Upgrade connectome-host to a release
  that skips its header for stamped messages, or set
  `ZULIP_ATTRIBUTE_DELIVERY=false` in the host environment or the server's
  `mcpl-servers.json` entry (a recipe `env` does not reach a server defined
  there).
