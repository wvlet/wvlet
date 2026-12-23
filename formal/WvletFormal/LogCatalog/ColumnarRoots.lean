/-
Licensed under the Apache License, Version 2.0.

Roots that hold the data files they cover only in root partition sets
(plans/2026-12-22-lstore-columnar-roots.md). Memory keeps, for the files a root at seq S covers, only
the removals after S (`tombs`), and the versions added after S (`tail`). The covered versions are in
partition sets, and an index holds their ids and seqs without the rest of the row.

- `run_full`: the covered versions with the removals applied, then the tail, are the versions of
  full replay. So every read at every version (`read_columnar`), and the next root, which folds the
  removals in (`next_root`), are those of full replay.
- `live_index`, `visible_index`: whether a key is live, or was visible at an earlier version (a file
  a clone inherits), is decided from the index and the removals alone.
- `read_live_sets`: a read at or after S needs no version removed by S, so it skips history sets.
- `resolve_untouched`: a set none of whose keys was removed is unchanged, so a compaction reuses it.
- `change_chunks`: the row of a table's last change at version `N` is found in memory or in the first
  chunk that holds one replaced after `N`, skipping the chunks that end at or before `N`.
- `killAll_dels`: one marker for `RetireAll` removes what a removal per live key does.
-/
import WvletFormal.LogCatalog.FullRoots

namespace Wvlet.LogCatalog.ColumnarRoots

open Wvlet.LogCatalog
open Wvlet.LogCatalog.FullRoots

variable {K V : Type} [DecidableEq K]

/-- Applies removals `(key, seq)`, in commit order. The first removal of a live version counts. -/
def resolve (tombs : List (K × Nat)) (vs : List (Row K V)) : List (Row K V) :=
  tombs.foldl (fun vs t => vs.map (kill t.2 t.1)) vs

theorem resolve_append (a b : List (K × Nat)) (vs : List (Row K V)) :
    resolve (a ++ b) vs = resolve b (resolve a vs) := by
  simp [resolve, List.foldl_append]

/-- What a reader holds after adopting a root: the covered versions stay in the root's sets. -/
structure State (K V : Type) where
  covered : List (Row K V)
  tombs : List (K × Nat)
  tail : List (Row K V)

/-- The versions a state stands for. -/
def State.full (c : State K V) : List (Row K V) := resolve c.tombs c.covered ++ c.tail

/-- Applies one operation: a removal of a covered key adds a removal row. -/
def applyC (seq : Nat) (c : State K V) : RelOp K V → State K V
  | .put k v => { c with tail := c.tail ++ [⟨k, v, seq, none⟩] }
  | .del k => { c with tombs := c.tombs ++ [(k, seq)], tail := c.tail.map (kill seq k) }
  | .upd k v =>
    if c.full.any (Row.liveFor k) then
      { c with
        tombs := c.tombs ++ [(k, seq)]
        tail := c.tail.map (kill seq k) ++ [⟨k, v, seq, none⟩] }
    else c

theorem applyC_full (seq : Nat) (c : State K V) (op : RelOp K V) :
    (applyC seq c op).full = applyV seq c.full op := by
  cases op with
  | put k v => simp [applyC, State.full, applyV]
  | del k => simp [applyC, State.full, applyV, resolve]
  | upd k v =>
    simp only [applyC, applyV]
    split
    · simp [State.full, resolve]
    · rfl

def runC : Nat → State K V → List (Batch K V) → State K V
  | _, c, [] => c
  | seq, c, b :: bs => runC (seq + 1) (b.foldl (applyC (seq + 1)) c) bs

theorem batch_full (seq : Nat) (b : Batch K V) (c : State K V) :
    (b.foldl (applyC seq) c).full = applyBatchV seq c.full b := by
  induction b generalizing c with
  | nil => rfl
  | cons op ops ih =>
    simp only [List.foldl_cons, applyBatchV] at ih ⊢
    rw [ih, applyC_full]

theorem run_full (log : List (Batch K V)) (seq : Nat) (c : State K V) :
    (runC seq c log).full = replayFrom seq c.full log := by
  induction log generalizing seq c with
  | nil => rfl
  | cons b bs ih => simp only [runC, replayFrom, ih, batch_full]

/-- Adopts a root: its versions are covered, and memory holds nothing. -/
def adopt (rows : List (Row K V)) : State K V := ⟨rows, [], []⟩

/-- Every retained read of a reader that adopted the root at `S` is that of full replay. -/
theorem read_columnar (log : List (Batch K V)) (f : Nat) (pins : List Nat) (S N : Nat)
    (hS : S ≤ log.length) (hf : f ≤ S) (hN : Retained f pins N) :
    read (runC S (adopt (rootRows f pins log S)) (log.drop S)).full N = read (replayV log) N := by
  rw [run_full]
  simpa [State.full, adopt, resolve] using read_root_tail log f pins S N hS hf hN

/-- The next root, built from the previous one's sets, the removals, and the tail. -/
theorem next_root (log : List (Batch K V)) (S : Nat) (hS : S ≤ log.length) :
    (runC S (adopt (replayV (log.take S))) (log.drop S)).full = replayV log := by
  rw [run_full, replayV_split log S hS]
  simp [State.full, adopt, resolve]

/-! ### Deciding liveness from the index -/

/-- An index entry: the version without its row. -/
def entry (r : Row K V) : Row K Unit := ⟨r.key, (), r.added, r.removed⟩

theorem entry_kill (seq : Nat) (k : K) (r : Row K V) : entry (kill seq k r) = kill seq k (entry r) := by
  unfold kill
  have : (entry r).liveFor k = r.liveFor k := rfl
  rw [this]
  split <;> rfl

theorem entry_resolve (tombs : List (K × Nat)) (vs : List (Row K V)) :
    (resolve tombs vs).map entry = resolve tombs (vs.map entry) := by
  induction tombs generalizing vs with
  | nil => rfl
  | cons t ts ih =>
    simp only [resolve, List.foldl_cons] at ih ⊢
    rw [ih]
    congr 1
    simp [List.map_map, Function.comp_def, entry_kill]

theorem live_index (c : State K V) (k : K) :
    c.full.any (Row.liveFor k) =
      ((resolve c.tombs (c.covered.map entry)).any (Row.liveFor k) || c.tail.any (Row.liveFor k)) := by
  rw [State.full, List.any_append, ← entry_resolve, List.any_map]
  rfl

theorem visible_index (c : State K V) (k : K) (N : Nat) :
    c.full.any (fun r => r.key == k && r.visibleAt N) =
      ((resolve c.tombs (c.covered.map entry)).any (fun r => r.key == k && r.visibleAt N) ||
        c.tail.any (fun r => r.key == k && r.visibleAt N)) := by
  rw [State.full, List.any_append, ← entry_resolve, List.any_map]
  rfl

/-! ### Live and history sets -/

omit [DecidableEq K] in
/-- A read at or after the root's seq sees no version removed by then. -/
theorem read_live_sets (vs : List (Row K V)) (S N : Nat) (h : S ≤ N)
    (hinv : ∀ r ∈ vs, ∀ x, r.removed = some x → x ≤ S) :
    read vs N = read (vs.filter fun r => r.removed.isNone) N := by
  unfold read
  congr 1
  rw [List.filter_filter]
  apply List.filter_congr
  intro r hr
  cases hx : r.removed with
  | none => simp
  | some x =>
    have := hinv r hr x hx
    simp [Row.visibleAt, hx]
    omega

/-- A set none of whose keys was removed is unchanged. -/
theorem resolve_untouched (tombs : List (K × Nat)) (vs : List (Row K V))
    (h : ∀ t ∈ tombs, ∀ r ∈ vs, r.key ≠ t.1) : resolve tombs vs = vs := by
  induction tombs with
  | nil => rfl
  | cons t ts ih =>
    have hk : vs.map (kill t.2 t.1) = vs := by
      conv => rhs; rw [← List.map_id vs]
      apply List.map_congr_left
      intro r hr
      have := h t (by simp) r hr
      simp [kill, Row.liveFor, this]
    simp only [resolve, List.foldl_cons, hk]
    exact ih fun t' ht' => h t' (List.mem_cons_of_mem _ ht')

/-! ### Retiring everything -/

/-- The marker of a `RetireAll` at `seq`: every live version is removed. -/
def killAll (seq : Nat) (r : Row K V) : Row K V :=
  if r.removed.isNone then { r with removed := some seq } else r

theorem killAll_dels (seq : Nat) (keys : List K) (vs : List (Row K V))
    (h : ∀ r ∈ vs, r.removed = none → r.key ∈ keys) :
    resolve (keys.map (·, seq)) vs = vs.map (killAll seq) := by
  induction keys generalizing vs with
  | nil =>
    simp only [List.map_nil, resolve, List.foldl_nil]
    conv => lhs; rw [← List.map_id vs]
    apply List.map_congr_left
    intro r hr
    cases hx : r.removed with
    | none => exact absurd (h r hr hx) (by simp)
    | some x => simp [killAll, hx]
  | cons k ks ih =>
    simp only [List.map_cons, resolve, List.foldl_cons] at ih ⊢
    rw [ih]
    · rw [List.map_map]
      apply List.map_congr_left
      intro r _
      by_cases hk : r.key = k <;> cases hx : r.removed <;>
        simp [killAll, kill, Row.liveFor, hk, hx]
    · intro r hr hn
      obtain ⟨q, hq, rfl⟩ := List.mem_map.mp hr
      by_cases hl : q.liveFor k
      · simp [kill, hl] at hn
      · simp only [kill, hl] at hn ⊢
        have hmem := h q hq (by simpa using hn)
        rcases List.mem_cons.mp hmem with e | e
        · exact absurd (by simp [Row.liveFor, e]; simpa using hn) hl
        · simpa using e

/-! ### Commits -/

/-- A commit's row: its transaction id and its seq. The log's rows are held newest first. -/
abbrev Commit (K : Type _) := K × Nat

/-- The commit of `tx` a read at `n` sees: the newest at or before `n`. -/
def commitOf (tx : K) (n : Nat) (cs : List (Commit K)) : Option (Commit K) :=
  cs.find? fun c => c.1 == tx && decide (c.2 ≤ n)

/-- Looking in the rows after the root, then in its chunks from the newest on, skipping those whose
id range can't hold the transaction, finds what the whole relation has. -/
theorem commit_chunks (tx : K) (n : Nat) (tail : List (Commit K)) (chunks : List (List (Commit K)))
    (mayHold : List (Commit K) → Bool)
    (hsound : ∀ c ∈ chunks, mayHold c = false → ∀ r ∈ c, r.1 ≠ tx) :
    (commitOf tx n tail).or ((chunks.filter mayHold).findSome? (commitOf tx n)) =
      commitOf tx n (tail ++ chunks.flatten) := by
  simp only [commitOf, List.find?_append]
  congr 1
  induction chunks with
  | nil => simp
  | cons c cs ih =>
    have ih' := ih fun d hd => hsound d (List.mem_cons_of_mem _ hd)
    simp only [List.flatten_cons, List.find?_append]
    cases hm : mayHold c with
    | true =>
      simp only [List.filter_cons, hm, ite_true, List.findSome?_cons, ih']
      cases h : commitOf tx n c with
      | none =>
        have h' : List.find? (fun c => c.1 == tx && decide (c.2 ≤ n)) c = none := h
        rw [h', Option.none_or]
      | some b =>
        have h' : List.find? (fun c => c.1 == tx && decide (c.2 ≤ n)) c = some b := h
        rw [h', Option.some_or]
    | false =>
      have hn : List.find? (fun c => c.1 == tx && decide (c.2 ≤ n)) c = none := by
        rw [List.find?_eq_none]
        intro r hr
        simp [hsound c (by simp) hm r hr]
      simp [hm, ih', hn]

/-! ### Table changes -/

/-- The version of `k` a read at `N` sees. -/
def changeAt (k : K) (N : Nat) (vs : List (Row K V)) : Option (Row K V) :=
  vs.find? fun r => r.key == k && r.visibleAt N

/-- A chunk holds the versions removed in its seq range, so one that ends at or before `N` holds
none a read at `N` sees: looking in memory, then in the other chunks in order, finds what the whole
relation has. -/
theorem change_chunks (k : K) (N : Nat) (memory : List (Row K V))
    (chunks : List (Nat × List (Row K V)))
    (hrange : ∀ c ∈ chunks, ∀ r ∈ c.2, ∃ x, r.removed = some x ∧ x ≤ c.1) :
    (changeAt k N memory).or
        ((chunks.filter fun c => decide (N < c.1)).findSome? fun c => changeAt k N c.2) =
      changeAt k N (memory ++ (chunks.map (·.2)).flatten) := by
  simp only [changeAt, List.find?_append]
  congr 1
  induction chunks with
  | nil => simp
  | cons c cs ih =>
    have ih' := ih fun d hd => hrange d (List.mem_cons_of_mem _ hd)
    simp only [List.map_cons, List.flatten_cons, List.find?_append]
    by_cases hc : N < c.1
    · simp only [List.filter_cons, hc, decide_true, ite_true, List.findSome?_cons, ih']
      cases h : List.find? (fun r => r.key == k && r.visibleAt N) c.2 <;> simp
    · have hn : List.find? (fun r => r.key == k && r.visibleAt N) c.2 = none := by
        rw [List.find?_eq_none]
        intro r hr
        obtain ⟨x, hx, hle⟩ := hrange c (by simp) r hr
        simp [Row.visibleAt, hx]
        omega
      simp [hc, ih', hn]

end Wvlet.LogCatalog.ColumnarRoots
