/-
Licensed under the Apache License, Version 2.0.

Why the protocol's rules are needed, as concrete runs:

- `det_needed`: when attempts produce different pages, a consumer that switches attempts holds a
  mix that equals no attempt's output; `Det` is a real assumption, which non-replayable fragments
  (`random`, memory-dependent order) break.
- `none_consumer_loss_gone` / `local_consumer_loss_replays`: under `none`, a consumer lost after an
  ack gets *gone* and the query retries; under `local` the same run replays.
- `stale_fetch_resends`: a retried fetch answers pages the consumer already holds, so the
  consumer must skip pages below its token.
-/
import WvletFormal.Exchange.Safety

namespace Wvlet.Exchange.Necessity

open Wvlet.Exchange

/-- Attempt `a` puts `100 * a + s` on page `s`: not deterministic. -/
def gen' (a s : Nat) : Nat := 100 * a + s

def cfg (l : Level) : Config := ⟨l, 2, 2, 1⟩

/-- Read page 0 from attempt 0, then page 1 from attempt 1. -/
def switchRun : List Event :=
  [.start, .start, .produce 0, .fetch 0 0, .produce 1, .produce 1, .fetch 1 1]

theorem det_needed :
    (run (cfg .disk) gen' switchRun).received = [0, 101] ∧
      ∀ a, [0, 101] ≠ (List.range 2).map (gen' a) := by
  refine ⟨by decide, ?_⟩
  intro a h
  simp [List.range_succ, gen'] at h
  omega

/-- Read both pages and ack them, lose the consumer, and fetch again from token 0. -/
def lossRun : List Event :=
  [.start, .produce 0, .produce 0, .fetch 0 0, .fetch 0 1, .fetch 0 2, .loseConsumer]

theorem none_consumer_loss_gone :
    ((Event.fetch 0 0).apply (cfg .volatile) (fun _ s => s) (run (cfg .volatile) (fun _ s => s) lossRun)).1
      = .gone := by decide

theorem local_consumer_loss_replays :
    ((Event.fetch 0 0).apply (cfg .disk) (fun _ s => s) (run (cfg .disk) (fun _ s => s) lossRun)).1
      = .pages [0] := by decide

theorem stale_fetch_resends :
    let s := run (cfg .disk) (fun _ s => s) [.start, .produce 0, .fetch 0 0]
    s.next = 1 ∧ ((Event.fetch 0 0).apply (cfg .disk) (fun _ s => s) s).1 = .pages [0] := by
  decide

end Wvlet.Exchange.Necessity
