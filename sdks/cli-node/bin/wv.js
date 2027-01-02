#!/usr/bin/env node
// `wv`, the interactive shell: the same as `wvlet repl`
process.argv.splice(2, 0, "repl");
await import("./wvlet.js");
