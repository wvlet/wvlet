// Runs the commands of the package. They need lib/main.js, which `pnpm run build` links
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const skip = fs.existsSync(path.join(root, "lib", "main.js")) ? false : "lib/main.js is not built";

function run(command, ...args) {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), "wvlet-cli-test-"));
  try {
    const { bin } = JSON.parse(fs.readFileSync(path.join(root, "package.json"), "utf8"));
    const result = spawnSync(process.execPath, [path.join(root, bin[command]), ...args], {
      encoding: "utf8",
      input: "",
      env: { ...process.env, WVLET_HOME: home, WVLET_NO_UPDATE_CHECK: "1", NO_COLOR: "1" },
    });
    assert.equal(result.status, 0, result.stderr);
    return result.stdout;
  } finally {
    fs.rmSync(home, { recursive: true, force: true });
  }
}

test("wvlet without a command prints its help", { skip }, () => {
  const help = run("wvlet");
  assert.match(help, /^usage: wvlet \[options\] <command>/);
  assert.match(help, /upgrade/);
  assert.equal(help, run("wvlet", "--help"));
});

test("a group without a command prints its help", { skip }, () => {
  assert.match(run("wvlet", "server", "job"), /^usage: wvlet server job /);
  assert.equal(run("wvlet", "server", "job"), run("wvlet", "server", "job", "-h"));
});

test("the help lists the command that only npm has", { skip }, () => {
  assert.match(run("wvlet"), /\[Setup\][\s\S]*^ +upgrade +Upgrade wvlet/m);
});

test("wv is the interactive shell", { skip }, () => {
  assert.match(run("wv", "-c", "select 40 + 2 as answer"), /42/);
});
