- A request sent before `initialize` (Antigravity `agy` sends
  `server/discover` first) is answered with JSON-RPC -32601 instead of
  closing the connection, and a notification before `initialize` is ignored.
  Up to 16 such messages are tolerated and `initialize` is still accepted
  after them; a 17th closes the connection with a log line.
