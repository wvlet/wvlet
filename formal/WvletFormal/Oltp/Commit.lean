/-
Licensed under the Apache License, Version 2.0.

Commit-time conflict checks of the OLTP engine (plans/2026-12-12-oltp-engine.md, "OLTP engine").

A transaction reads a snapshot at its read version `rv` without locks, computes its writes from
what it read (`run`, which may look only at the keys of its read set, `dep`), and asks to commit.
The sequencer gives each committed transaction the next version: the log is the list of committed
write sets, and entry i (from 0) is version i + 1. The resolvers reject a transaction when a key
of its check set was written by a version after `rv`:

- SSI checks its read set (FoundationDB: blind writes don't conflict).
- SI checks its write set (first committer wins).

Theorems:

- `history_checked`: every committed transaction's check set is untouched by the versions between
  its read version and its own.
- `si_first_committer_wins`: an SI transaction shares no written key with any transaction that
  committed after its read version and before it.
- `serial_of_covered` / `ssi_serializable`: when every transaction's check set covers its reads
  (always under SSI; under SI when it writes every key it reads), the log equals running the
  committed transactions one at a time, each reading the latest state (`serialLog`).
- `invariant_every_version`: when every check covers its reads (`Covered`), a state invariant
  every transaction keeps when run alone holds at every version of the log. Under SI without
  covering, write skew can break such an invariant.
- `block_commits_once` / `blocks_as_attempts`: a `transaction { … }` block that runs again after a
  conflict, as a new transaction with a new read version, commits at most once, and the history is
  that of its submitted attempts as separate transactions, so the theorems above hold for it.
- `resolvers_decide_same`: resolvers that each keep the writes of their own keys (any `owner`
  function onto `0..r-1`) reject exactly when one resolver over all keys would.
- `window_decides_same`: a resolver that keeps only the writes after version `lo` decides as one
  with the full history for every read version at or after `lo`.
- `extra_rejections`: a resolver that rejects more transactions than these rules do, such as those
  that read before the writes it still has room to keep, has the history of the rest submitted
  alone. So every theorem above holds for it.
-/

namespace Wvlet.Oltp

/-- The value of each key, `none` when absent. -/
abbrev State (K V : Type) := K → Option V

/-- A write set: keys with their new values, `none` for a delete, applied in order. -/
abbrev Writes (K V : Type) := List (K × Option V)

variable {K V : Type} [DecidableEq K]

def State.empty : State K V := fun _ => none

/-- Apply a write set: the last write of a key wins. -/
def apply (s : State K V) (ws : Writes K V) : State K V :=
  fun k => ws.foldl (fun acc w => if w.1 = k then w.2 else acc) (s k)

/-- Apply write sets in order. -/
def applyAll (s : State K V) (log : List (Writes K V)) : State K V := log.foldl apply s

/-- The state at version v: the first v write sets of the log applied to the empty state. -/
def stateAt (log : List (Writes K V)) (v : Nat) : State K V := applyAll State.empty (log.take v)

inductive Iso where
  | si
  | ssi
  deriving DecidableEq, Repr

/-- A transaction: it reads `reads` at version `rv` and writes `run` of what it read. -/
structure Txn (K V : Type) where
  iso : Iso
  rv : Nat
  reads : K → Bool
  run : State K V → Writes K V
  dep : ∀ s1 s2 : State K V, (∀ k, reads k = true → s1 k = s2 k) → run s1 = run s2

/-- The key is written by the write set. -/
def writesKey (ws : Writes K V) (k : K) : Bool := ws.any fun w => w.1 = k

/-- The keys the resolvers check, given the transaction's write set. -/
def checkSet (t : Txn K V) (ws : Writes K V) : K → Bool :=
  match t.iso with
  | .ssi => t.reads
  | .si => writesKey ws

/-- A key of `p` was written by a version after `rv`. -/
def conflict (log : List (Writes K V)) (rv : Nat) (p : K → Bool) : Bool :=
  (log.drop rv).any fun ws => ws.any fun w => p w.1

/-- The read version is not in the future, and inside the window of kept versions. -/
def rvOk (window : Option Nat) (n rv : Nat) : Bool :=
  decide (rv ≤ n) &&
    match window with
    | none => true
    | some w => decide (n ≤ rv + w)

/-- The sequencer and resolvers accept the transaction with write set ws at log length n. -/
def accept (window : Option Nat) (log : List (Writes K V)) (t : Txn K V) (ws : Writes K V) : Bool :=
  rvOk window log.length t.rv && !conflict log t.rv (checkSet t ws)

/-- Submit a transaction: it runs on its snapshot, and commits as the next version or not. -/
def submit (window : Option Nat) (log : List (Writes K V)) (t : Txn K V) : Option (Writes K V) :=
  let ws := t.run (stateAt log t.rv)
  if accept window log t ws then some ws else none

/-- The committed transactions with their write sets, after submitting `ts` in order. -/
def runHist (window : Option Nat) :
    List (Txn K V × Writes K V) → List (Txn K V) → List (Txn K V × Writes K V)
  | hist, [] => hist
  | hist, t :: ts =>
    match submit window (hist.map (·.2)) t with
    | some ws => runHist window (hist ++ [(t, ws)]) ts
    | none => runHist window hist ts

/-- The log after submitting `ts` to an empty store. -/
def runLog (window : Option Nat) (ts : List (Txn K V)) : List (Writes K V) :=
  (runHist window [] ts).map (·.2)

/-- Run transactions one at a time, each on the latest state. -/
def serialLog (cs : List (Txn K V)) : List (Writes K V) :=
  cs.foldl (fun log c => log ++ [c.run (stateAt log log.length)]) []

/-- The check set covers what the transaction reads. -/
def Covered (t : Txn K V) : Prop :=
  t.iso = .ssi ∨ ∀ s k, t.reads k = true → writesKey (t.run s) k = true

/-- The committed transaction passed its check against the log before it. -/
def Checked (log : List (Writes K V)) (t : Txn K V) (ws : Writes K V) : Prop :=
  t.rv ≤ log.length ∧ ws = t.run (stateAt log t.rv) ∧
    ∀ e ∈ log.drop t.rv, ∀ w ∈ e, checkSet t ws w.1 = false

/-! ### State lemmas -/

theorem apply_append (s : State K V) (a b : Writes K V) : apply s (a ++ b) = apply (apply s a) b := by
  funext k; simp [apply, List.foldl_append]

theorem applyAll_append (s : State K V) (a b : List (Writes K V)) :
    applyAll s (a ++ b) = applyAll (applyAll s a) b := by
  simp [applyAll, List.foldl_append]

theorem foldl_unwritten (ws : Writes K V) (k : K) (acc : Option V) (h : ∀ w ∈ ws, w.1 ≠ k) :
    ws.foldl (fun acc w => if w.1 = k then w.2 else acc) acc = acc := by
  induction ws generalizing acc with
  | nil => rfl
  | cons w ws ih =>
    simp only [List.foldl_cons]
    have hw : ¬ w.1 = k := h w (by simp)
    simp only [hw, ↓reduceIte]
    exact ih acc (fun w' hw => h w' (by simp [hw]))

theorem apply_unwritten (s : State K V) (ws : Writes K V) (k : K) (h : ∀ w ∈ ws, w.1 ≠ k) :
    apply s ws k = s k := foldl_unwritten ws k (s k) h

theorem applyAll_unwritten (s : State K V) (log : List (Writes K V)) (k : K)
    (h : ∀ e ∈ log, ∀ w ∈ e, w.1 ≠ k) : applyAll s log k = s k := by
  induction log generalizing s with
  | nil => rfl
  | cons e log ih =>
    show applyAll (apply s e) log k = s k
    rw [ih (apply s e) (fun e' he => h e' (by simp [he]))]
    exact apply_unwritten s e k (h e (by simp))

theorem stateAt_length (log : List (Writes K V)) : stateAt log log.length = applyAll State.empty log := by
  simp [stateAt]

/-- A key no version after rv wrote reads the same at rv and at the end of the log. -/
theorem stateAt_unwritten (log : List (Writes K V)) (rv : Nat) (k : K)
    (h : ∀ e ∈ log.drop rv, ∀ w ∈ e, w.1 ≠ k) : stateAt log rv k = stateAt log log.length k := by
  rw [stateAt_length]
  conv => rhs; rw [← List.take_append_drop rv log]
  rw [applyAll_append, applyAll_unwritten _ _ k h]
  rfl

theorem stateAt_append_le (log : List (Writes K V)) (ws : Writes K V) (v : Nat) (hv : v ≤ log.length) :
    stateAt (log ++ [ws]) v = stateAt log v := by
  simp [stateAt, List.take_append_of_le_length hv]

theorem stateAt_append_last (log : List (Writes K V)) (ws : Writes K V) :
    stateAt (log ++ [ws]) (log.length + 1) = apply (stateAt log log.length) ws := by
  rw [stateAt, List.take_of_length_le (by simp), stateAt_length, applyAll_append]
  rfl

/-! ### The check -/

omit [DecidableEq K] in
theorem conflict_false (log : List (Writes K V)) (rv : Nat) (p : K → Bool) :
    conflict log rv p = false ↔ ∀ e ∈ log.drop rv, ∀ w ∈ e, p w.1 = false := by
  simp [conflict]

theorem submit_checked (window : Option Nat) (log : List (Writes K V)) (t : Txn K V)
    (ws : Writes K V) (h : submit window log t = some ws) : Checked log t ws := by
  simp only [submit] at h
  split at h
  · next ha =>
    cases h
    simp only [accept, Bool.and_eq_true, Bool.not_eq_true'] at ha
    refine ⟨?_, rfl, (conflict_false _ _ _).1 ha.2⟩
    have h1 := ha.1
    simp only [rvOk, Bool.and_eq_true, decide_eq_true_eq] at h1
    exact h1.1
  · cases h

/-- Every committed transaction passed its check against the log before it. -/
theorem history_checked (window : Option Nat) (ts : List (Txn K V)) :
    ∀ i (h : i < (runHist window [] ts).length),
      Checked (((runHist window [] ts).take i).map (·.2)) (runHist window [] ts)[i].1
        (runHist window [] ts)[i].2 := by
  suffices ∀ hist, (∀ i (h : i < hist.length),
      Checked ((hist.take i).map (·.2)) hist[i].1 hist[i].2) →
      ∀ i (h : i < (runHist window hist ts).length),
        Checked (((runHist window hist ts).take i).map (·.2)) (runHist window hist ts)[i].1
          (runHist window hist ts)[i].2 from
    this [] (fun _ h => absurd h (Nat.not_lt_zero _))
  induction ts with
  | nil => intro hist h; exact h
  | cons t ts ih =>
    intro hist hh
    cases hs : submit window (hist.map (·.2)) t with
    | none => simp only [runHist, hs]; exact ih hist hh
    | some ws =>
      simp only [runHist, hs]
      apply ih
      intro i hi
      simp only [List.length_append, List.length_singleton] at hi
      by_cases hlt : i < hist.length
      · rw [List.getElem_append_left hlt, List.take_append_of_le_length (Nat.le_of_lt hlt)]
        exact hh i hlt
      · have hi' : i = hist.length := by omega
        subst hi'
        simp only [List.getElem_append_right (Nat.le_refl _), Nat.sub_self,
          List.getElem_cons_zero, List.take_append_of_le_length (Nat.le_refl _),
          List.take_length]
        exact submit_checked window _ t ws hs

/-- An SI transaction shares no written key with a transaction that committed after its read
version and before it. -/
theorem si_first_committer_wins (window : Option Nat) (ts : List (Txn K V)) (i : Nat)
    (hi : i < (runHist window [] ts).length) (hsi : (runHist window [] ts)[i].1.iso = .si) :
    ∀ e ∈ (((runHist window [] ts).take i).map (·.2)).drop (runHist window [] ts)[i].1.rv,
      ∀ w ∈ e, writesKey (runHist window [] ts)[i].2 w.1 = false := by
  have h := (history_checked window ts i hi).2.2
  simp only [checkSet, hsi] at h
  exact h

/-- An SSI transaction read keys that no transaction changed between its read version and its
own. -/
theorem ssi_reads_unchanged (window : Option Nat) (ts : List (Txn K V)) (i : Nat)
    (hi : i < (runHist window [] ts).length) (hssi : (runHist window [] ts)[i].1.iso = .ssi) :
    ∀ e ∈ (((runHist window [] ts).take i).map (·.2)).drop (runHist window [] ts)[i].1.rv,
      ∀ w ∈ e, (runHist window [] ts)[i].1.reads w.1 = false := by
  have h := (history_checked window ts i hi).2.2
  simp only [checkSet, hssi] at h
  exact h

/-! ### Serializability -/

/-- A covered transaction that passed its check wrote what it would write on the latest state. -/
theorem checked_run_latest (log : List (Writes K V)) (t : Txn K V) (ws : Writes K V)
    (hc : Covered t) (h : Checked log t ws) : ws = t.run (stateAt log log.length) := by
  obtain ⟨_, hws, hchk⟩ := h
  subst hws
  apply t.dep
  intro k hk
  apply stateAt_unwritten
  intro e he w hw heq
  have hx := hchk e he w hw
  rw [heq] at hx
  rcases hc with hssi | hsub
  · simp [checkSet, hssi, hk] at hx
  · cases hiso : t.iso
    · simp only [checkSet, hiso] at hx
      rw [hsub _ k hk] at hx
      cases hx
    · simp [checkSet, hiso, hk] at hx

theorem serialLog_append (cs : List (Txn K V)) (c : Txn K V) :
    serialLog (cs ++ [c]) = serialLog cs ++ [c.run (stateAt (serialLog cs) (serialLog cs).length)] := by
  simp [serialLog, List.foldl_append]

/-- When every transaction's check covers its reads, the log equals running the committed
transactions one at a time in version order. -/
theorem serial_of_covered (window : Option Nat) (ts : List (Txn K V)) (hc : ∀ t ∈ ts, Covered t) :
    runLog window ts = serialLog ((runHist window [] ts).map (·.1)) := by
  suffices ∀ hist, hist.map (·.2) = serialLog (hist.map (·.1)) →
      (runHist window hist ts).map (·.2) = serialLog ((runHist window hist ts).map (·.1)) from
    this [] rfl
  induction ts with
  | nil => intro hist h; exact h
  | cons t ts ih =>
    intro hist hh
    cases hs : submit window (hist.map (·.2)) t with
    | none => simp only [runHist, hs]; exact ih (fun t' ht' => hc t' (by simp [ht'])) hist hh
    | some ws =>
      simp only [runHist, hs]
      apply ih (fun t' ht' => hc t' (by simp [ht']))
      have hw := checked_run_latest _ t ws (hc t (by simp)) (submit_checked window _ t ws hs)
      simp only [List.map_append, List.map_cons, List.map_nil, serialLog_append, ← hh, hw]

/-- Under SSI the history is serializable in commit order. -/
theorem ssi_serializable (window : Option Nat) (ts : List (Txn K V)) (h : ∀ t ∈ ts, t.iso = .ssi) :
    runLog window ts = serialLog ((runHist window [] ts).map (·.1)) :=
  serial_of_covered window ts (fun t ht => Or.inl (h t ht))

/-- When every check covers its reads, an invariant that every transaction keeps when run alone on
the latest state holds at every version of the log. -/
theorem invariant_every_version (window : Option Nat) (ts : List (Txn K V)) (P : State K V → Prop)
    (h0 : P State.empty) (hc : ∀ t ∈ ts, Covered t) (hp : ∀ t ∈ ts, ∀ s, P s → P (apply s (t.run s))) :
    ∀ v, P (stateAt (runLog window ts) v) := by
  suffices ∀ hist, (∀ v, P (stateAt (hist.map (·.2)) v)) →
      ∀ v, P (stateAt ((runHist window hist ts).map (·.2)) v) from
    this [] (fun v => by simpa [stateAt, applyAll] using h0)
  induction ts with
  | nil => intro hist h; exact h
  | cons t ts ih =>
    intro hist hh
    cases hs : submit window (hist.map (·.2)) t with
    | none =>
      simp only [runHist, hs]
      exact ih (fun t' ht' => hc t' (by simp [ht'])) (fun t' ht' => hp t' (by simp [ht'])) hist hh
    | some ws =>
      simp only [runHist, hs]
      apply ih (fun t' ht' => hc t' (by simp [ht'])) (fun t' ht' => hp t' (by simp [ht']))
      have hw := checked_run_latest _ t ws (hc t (by simp)) (submit_checked window _ t ws hs)
      intro v
      simp only [List.map_append, List.map_cons, List.map_nil]
      by_cases hv : v ≤ (hist.map (·.2)).length
      · rw [stateAt_append_le _ _ _ hv]; exact hh v
      · have hlen : (hist.map (·.2) ++ [ws]).length ≤ v := by simp at hv ⊢; omega
        have : stateAt (hist.map (·.2) ++ [ws]) v =
            stateAt (hist.map (·.2) ++ [ws]) ((hist.map (·.2)).length + 1) := by
          rw [stateAt, stateAt, List.take_of_length_le hlen, List.take_of_length_le (by simp)]
        rw [this, stateAt_append_last, hw]
        exact hp t (by simp) _ (hh _)

/-! ### Blocks that run again after a conflict -/

/-- The history, with each entry's block, after submitting attempts in order. An attempt names the
block it runs; a block that committed is not run again. -/
def runBlocks (window : Option Nat) :
    List (Nat × Txn K V × Writes K V) → List (Nat × Txn K V) → List (Nat × Txn K V × Writes K V)
  | hist, [] => hist
  | hist, (b, t) :: as =>
    if b ∈ hist.map (·.1) then runBlocks window hist as
    else match submit window (hist.map (·.2.2)) t with
      | some ws => runBlocks window (hist ++ [(b, t, ws)]) as
      | none => runBlocks window hist as

/-- However often a block runs again, it commits at most once. -/
theorem block_commits_once (window : Option Nat) (as : List (Nat × Txn K V)) :
    ((runBlocks window [] as).map (·.1)).Nodup := by
  suffices ∀ hist : List (Nat × Txn K V × Writes K V), (hist.map (·.1)).Nodup →
      ((runBlocks window hist as).map (·.1)).Nodup from this [] (by simp)
  induction as with
  | nil => intro hist h; exact h
  | cons a as ih =>
    obtain ⟨b, t⟩ := a
    intro hist hh
    simp only [runBlocks]
    split
    · exact ih hist hh
    · next hb =>
      split
      · apply ih
        simp only [List.map_append, List.map_cons, List.map_nil]
        refine List.nodup_append.2 ⟨hh, by simp, ?_⟩
        intro x hx y hy hxy
        simp only [List.mem_singleton] at hy
        exact hb (hy ▸ hxy ▸ hx)
      · exact ih hist hh

/-- The history of blocks is the history of some of their attempts, in order, submitted as
transactions of their own. -/
theorem blocks_as_attempts (window : Option Nat) (as : List (Nat × Txn K V)) :
    ∃ ts, ts.Sublist (as.map (·.2)) ∧
      (runBlocks window [] as).map (·.2) = runHist window [] ts := by
  suffices ∀ hist : List (Nat × Txn K V × Writes K V), ∃ ts, ts.Sublist (as.map (·.2)) ∧
      (runBlocks window hist as).map (·.2) = runHist window (hist.map (·.2)) ts from this []
  induction as with
  | nil => intro hist; exact ⟨[], by simp, rfl⟩
  | cons a as ih =>
    obtain ⟨b, t⟩ := a
    intro hist
    by_cases hb : b ∈ hist.map (·.1)
    · obtain ⟨ts, hsub, h⟩ := ih hist
      exact ⟨ts, hsub.trans (List.sublist_cons_self _ _), by simp only [runBlocks, hb, ite_true, h]⟩
    · have hm : (hist.map (·.2)).map (·.2) = hist.map (·.2.2) := by simp [List.map_map]
      cases hs : submit window (hist.map (·.2.2)) t with
      | some ws =>
        obtain ⟨ts, hsub, h⟩ := ih (hist ++ [(b, t, ws)])
        refine ⟨t :: ts, by simpa using hsub, ?_⟩
        simp only [runBlocks, hb, ite_false, hs, h, runHist, hm, List.map_append, List.map_cons,
          List.map_nil]
      | none =>
        obtain ⟨ts, hsub, h⟩ := ih hist
        refine ⟨t :: ts, by simpa using hsub, ?_⟩
        simp only [runBlocks, hb, ite_false, hs, h, runHist, hm]

/-- Under SSI, blocks that run again are still serializable in commit order. -/
theorem blocks_serializable (window : Option Nat) (as : List (Nat × Txn K V))
    (h : ∀ a ∈ as, a.2.iso = .ssi) :
    (runBlocks window [] as).map (·.2.2) =
      serialLog ((runBlocks window [] as).map (·.2.1)) := by
  obtain ⟨ts, hsub, heq⟩ := blocks_as_attempts window as
  have hs := ssi_serializable window ts (fun t ht => by
    obtain ⟨a, ha, rfl⟩ := List.mem_map.1 (hsub.subset ht)
    exact h a ha)
  have h1 := congrArg (List.map Prod.snd) heq
  have h2 := congrArg (List.map Prod.fst) heq
  simp only [List.map_map] at h1 h2
  simp only [runLog] at hs
  exact h1.trans (hs.trans (congrArg serialLog h2.symm))

/-! ### Resolvers and the history window -/

/-- Resolver i keeps only the writes of the keys it owns. -/
def restrict (owner : K → Nat) (i : Nat) (log : List (Writes K V)) : List (Writes K V) :=
  log.map fun ws => ws.filter fun w => owner w.1 = i

/-- r resolvers each check the part of p they own against their own history. -/
def resolversConflict (r : Nat) (owner : K → Nat) (log : List (Writes K V)) (rv : Nat) (p : K → Bool) :
    Bool :=
  (List.range r).any fun i => conflict (restrict owner i log) rv p

omit [DecidableEq K] in
theorem conflict_restrict (owner : K → Nat) (i : Nat) (log : List (Writes K V)) (rv : Nat) (p : K → Bool) :
    conflict (restrict owner i log) rv p = conflict log rv (fun k => p k && owner k = i) := by
  simp only [conflict, restrict, ← List.map_drop, List.any_map]
  congr 1
  funext ws
  induction ws with
  | nil => rfl
  | cons w ws ih =>
    simp only [Function.comp, List.filter_cons, List.any_cons] at ih ⊢
    by_cases ho : owner w.1 = i <;> simp_all

omit [DecidableEq K] in
/-- Splitting the keys among resolvers rejects exactly when one resolver would. -/
theorem resolvers_decide_same (r : Nat) (owner : K → Nat) (hown : ∀ k, owner k < r)
    (log : List (Writes K V)) (rv : Nat) (p : K → Bool) :
    resolversConflict r owner log rv p = conflict log rv p := by
  simp only [resolversConflict, conflict_restrict]
  apply Bool.eq_iff_iff.2
  simp only [conflict, List.any_eq_true, List.mem_range, Bool.and_eq_true, decide_eq_true_eq]
  constructor
  · rintro ⟨i, _, e, he, w, hw, hp, _⟩
    exact ⟨e, he, w, hw, hp⟩
  · rintro ⟨e, he, w, hw, hp⟩
    exact ⟨owner w.1, hown w.1, e, he, w, hw, hp, rfl⟩

omit [DecidableEq K] in
/-- A resolver that keeps the writes after version lo decides as one with the full history, for
a read version at or after lo. -/
theorem window_decides_same (log : List (Writes K V)) (lo rv : Nat) (h : lo ≤ rv) (p : K → Bool) :
    conflict (log.drop lo) (rv - lo) p = conflict log rv p := by
  simp only [conflict, List.drop_drop]
  congr 2
  omega

/-- `runHist` with resolvers that may also reject a transaction for a reason of their own. -/
def runHistWith (extra : List (Writes K V) → Txn K V → Bool) (window : Option Nat) :
    List (Txn K V × Writes K V) → List (Txn K V) → List (Txn K V × Writes K V)
  | hist, [] => hist
  | hist, t :: ts =>
    if extra (hist.map (·.2)) t then runHistWith extra window hist ts
    else match submit window (hist.map (·.2)) t with
      | some ws => runHistWith extra window (hist ++ [(t, ws)]) ts
      | none => runHistWith extra window hist ts

/-- Extra rejections leave the history of the other transactions submitted alone. -/
theorem extra_rejections (extra : List (Writes K V) → Txn K V → Bool) (window : Option Nat)
    (hist : List (Txn K V × Writes K V)) (ts : List (Txn K V)) :
    ∃ ts', ts'.Sublist ts ∧ runHistWith extra window hist ts = runHist window hist ts' := by
  induction ts generalizing hist with
  | nil => exact ⟨[], List.Sublist.refl _, rfl⟩
  | cons t ts ih =>
    by_cases he : extra (hist.map (·.2)) t = true
    · obtain ⟨ts', hsub, heq⟩ := ih hist
      exact ⟨ts', hsub.cons t, by simp only [runHistWith, he, ↓reduceIte, heq]⟩
    · cases hs : submit window (hist.map (·.2)) t with
      | none =>
        obtain ⟨ts', hsub, heq⟩ := ih hist
        exact ⟨t :: ts', hsub.cons_cons t, by simp only [runHistWith, he, runHist, hs]; exact heq⟩
      | some ws =>
        obtain ⟨ts', hsub, heq⟩ := ih (hist ++ [(t, ws)])
        exact ⟨t :: ts', hsub.cons_cons t, by simp only [runHistWith, he, runHist, hs]; exact heq⟩

end Wvlet.Oltp
