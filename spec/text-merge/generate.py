#!/usr/bin/env python3
"""Records `git merge-file --diff3` merges of random edits as diff3-cases.json.

Diff3Test replays the cases, so CI and the JS and Native tests need no git. Run from the
repository root: python3 spec/text-merge/generate.py
"""
import json
import os
import random
import subprocess
import tempfile

VOCAB = [
    "# Notes", "## Design", "## Tests", "", "", "", "- item one", "- item two", "- item three",
    "}", "}", "  return x", "def f(x):", "Some prose that runs for a while.",
    "日本語の行", "naïve café", "emoji 🎉 line", "| a | b |", "|---|---|", "```", "> quote",
]


def rand_line(rng):
    if rng.random() < 0.6:
        return rng.choice(VOCAB)
    return "line %d %s" % (rng.randrange(1000), rng.choice(["alpha", "beta", "gamma", "δέλτα"]))


def edit(rng, lines):
    out = list(lines)
    for _ in range(rng.randrange(0, 4)):
        op = rng.random()
        if not out or op < 0.35:
            out.insert(rng.randrange(len(out) + 1), rand_line(rng))
        elif op < 0.6:
            del out[rng.randrange(len(out))]
        else:
            out[rng.randrange(len(out))] = rand_line(rng)
    return out


def render(lines, eol, final):
    text = eol.join(lines)
    if lines and final:
        text += eol
    return text


def main():
    rng = random.Random(20261216)
    cases = []
    with tempfile.TemporaryDirectory() as d:
        paths = [os.path.join(d, n) for n in ("ours", "base", "theirs")]
        for _ in range(300):
            base = [rand_line(rng) for _ in range(rng.randrange(0, 14))]
            ours = edit(rng, base)
            theirs = edit(rng, base) if rng.random() < 0.8 else list(ours)
            eol = "\r\n" if rng.random() < 0.15 else "\n"
            texts = [
                render(ours, eol, rng.random() < 0.85),
                render(base, eol, rng.random() < 0.85),
                render(theirs, eol, rng.random() < 0.85),
            ]
            for p, t in zip(paths, texts):
                with open(p, "w", encoding="utf-8", newline="") as f:
                    f.write(t)
            r = subprocess.run(
                ["git", "merge-file", "-p", "--diff3", "--diff-algorithm=histogram",
                 "-L", "ours", "-L", "base", "-L", "theirs"] + paths,
                capture_output=True,
            )
            if r.returncode < 0 or r.returncode > 100:
                raise SystemExit(r.stderr.decode())
            cases.append({
                "base": texts[1], "ours": texts[0], "theirs": texts[2],
                "merged": r.stdout.decode("utf-8"), "conflicts": r.returncode,
            })
    with open("spec/text-merge/diff3-cases.json", "w", encoding="utf-8") as f:
        json.dump(cases, f, ensure_ascii=False, indent=0)
        f.write("\n")


if __name__ == "__main__":
    main()
