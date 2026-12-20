# Byte readers for ASCII string vectors

## Goals

- Finish the phase-1 readers of [byte-backed computed strings](2026-12-20-byte-backed-computed-strings.md): `length`, the digests, and IN lists over a string column held as ASCII bytes (`integer_text_bytes`) read the bytes and build no String per row.
- Measure each on 40M synthetic keys against main; ship only with a gain above noise.

## Background

- #3423 made `k::string` an ASCII byte vector (`StrVec.asciiBytes`). Its readers so far are `to_utf8`/`encode`, `=`/`!=` with a constant, and group/join keys. Every other reader builds the Strings once per vector, which costs about what the bytes saved.
- `CastExpr.textBytes` is dropped by `FragmentWriter`, so a distributed worker's casts build Strings.

## Design

Lane: pre-approved (transcribes the approved spec's phase-1 reader list; merge authorized in the launch prompt).

- New toggle `ascii_byte_readers` (default on), so the readers A/B against their absence in one build and follow the engine's one-toggle-per-change rule. With it off, every reader takes the String path.
- `length`/`char_length`/`strlen` over ASCII bytes return the byte length. A vector kernel in its own object, set on the call by a `Lowering` rewrite, as `Utf8Kernel` is.
- `sha256`/`md5`/`sha1` of a string digest each row's byte slice instead of `String.getBytes`. Same kernel mechanism.
- `IN (...)` over a string column: the values go into a table keyed by `String.hashCode`; an ASCII byte row probes with `StrVec.asciiHash` and compares with `asciiEquals`. `InList` gets a flag field, as `substringRegions` is.
- Non-ASCII or String-held vectors keep today's per-row path, so results are identical either way.
- Distributed fragments: carry `CastExpr.textBytes` and the new `InList` flag, and bump `FragmentCodec.Version` to 4. design/distributed.md ties fragments to one build by the version check, and the fragment codec has no Lean model or protocol gate (formal-verification lists the exchange protocol, not the codec), so this is permitted.
- Tests: kernel results equal the String path on nulls, negatives, `Long.MinValue`, empty and non-ASCII strings; the flag reaches the calls; rows equal with the flag on and off; fragment round-trip keeps both flags.

## Alternatives and Why Not?

- No toggle, readers always on behind `integer_text_bytes` (as #3423's equality reader): simpler, but no in-build A/B and against the engine's toggle rule.
- Leave fragments dropping `textBytes`: distributed casts would keep paying for Strings for no reason, since the version bump is the only cost.
