/-
Licensed under the Apache License, Version 2.0.

Secondary index consistency in the OLTP engine (plans/2026-12-12-oltp-engine.md, "Storage").

A table with a primary key pk and an indexed column c stores row pk as `(c, payload)` at key
`row pk`, and its index as entries at keys `ix c pk`, in the same key space. A transaction is a
list of row operations (`upsert`, `delete`). It reads each row it changes and writes, in its own
write set, the row and the index entries: it removes the entry of the old row and adds the entry
of the new one.

- `index_consistent`: under SI, SSI, or a mix, at every version of the log an index entry
  `(v, pk)` exists exactly when row pk exists with indexed value v. `index_sub_table` is the half
  that lookups rely on: an index entry never points to a missing or changed row.

Both isolation levels work because a transaction writes every row it reads, so its check covers
its reads (`Covered`), and the history runs as if serial (`invariant_every_version`).
-/
import WvletFormal.Oltp.Commit

namespace Wvlet.Oltp.Index

open Wvlet.Oltp

/-- A key of the table or of its index. -/
inductive Key where
  | row (pk : Nat)
  | ix (v pk : Nat)
  deriving DecidableEq, Repr

/-- A row is `(indexed value, payload)`; an index entry holds `mark`. -/
abbrev Val := Nat × Nat

def mark : Val := (0, 0)

inductive RowOp where
  | upsert (pk c p : Nat)
  | delete (pk : Nat)
  deriving Repr

def RowOp.pk : RowOp → Nat
  | .upsert pk _ _ => pk
  | .delete pk => pk

/-- Remove the index entry of the row the state holds at pk. -/
def unindex (s : State Key Val) (pk : Nat) : Writes Key Val :=
  match s (.row pk) with
  | some (c0, _) => [(.ix c0 pk, none)]
  | none => []

def opWrites (s : State Key Val) : RowOp → Writes Key Val
  | .upsert pk c p => unindex s pk ++ [(.row pk, some (c, p)), (.ix c pk, some mark)]
  | .delete pk => unindex s pk ++ [(.row pk, none)]

/-- The write set of row operations: each sees the earlier ones. -/
def opsWrites : State Key Val → List RowOp → Writes Key Val
  | _, [] => []
  | s, o :: os => opWrites s o ++ opsWrites (apply s (opWrites s o)) os

def opsReads (os : List RowOp) : Key → Bool
  | .row pk => os.any fun o => o.pk = pk
  | .ix _ _ => false

theorem opWrites_congr (s1 s2 : State Key Val) (o : RowOp) (h : s1 (.row o.pk) = s2 (.row o.pk)) :
    opWrites s1 o = opWrites s2 o := by
  cases o <;> simp_all [opWrites, unindex, RowOp.pk]

theorem opsWrites_dep (os : List RowOp) (s1 s2 : State Key Val)
    (h : ∀ k, opsReads os k = true → s1 k = s2 k) : opsWrites s1 os = opsWrites s2 os := by
  induction os generalizing s1 s2 with
  | nil => rfl
  | cons o os ih =>
    have ho : opWrites s1 o = opWrites s2 o :=
      opWrites_congr s1 s2 o (h _ (by simp [opsReads]))
    simp only [opsWrites, ho]
    congr 1
    apply ih
    intro k hk
    simp only [apply]
    congr 1
    apply h
    cases k with
    | row pk => simp only [opsReads, List.any_cons] at hk ⊢; simp [hk]
    | ix _ _ => simp [opsReads] at hk

/-- A transaction of row operations. -/
def rowTxn (iso : Iso) (rv : Nat) (os : List RowOp) : Txn Key Val where
  iso := iso
  rv := rv
  reads := opsReads os
  run := fun s => opsWrites s os
  dep := opsWrites_dep os

theorem writesKey_append (a b : Writes Key Val) (k : Key) :
    writesKey (a ++ b) k = (writesKey a k || writesKey b k) := by
  simp [writesKey, List.any_append]

theorem rowTxn_covered (iso : Iso) (rv : Nat) (os : List RowOp) : Covered (rowTxn iso rv os) := by
  right
  intro s k hk
  simp only [rowTxn] at hk ⊢
  induction os generalizing s with
  | nil => cases k <;> simp [opsReads] at hk
  | cons o os ih =>
    simp only [opsWrites, writesKey_append, Bool.or_eq_true]
    cases k with
    | ix _ _ => simp [opsReads] at hk
    | row pk =>
      simp only [opsReads, List.any_cons, Bool.or_eq_true, decide_eq_true_eq] at hk
      rcases hk with hk | hk
      · left
        cases o <;> simp_all [opWrites, writesKey, RowOp.pk]
      · right
        exact ih _ (by simpa [opsReads] using hk)

/-- An index entry exists exactly when its row exists with that indexed value. -/
def IndexInv (s : State Key Val) : Prop :=
  ∀ v pk, (s (.ix v pk)).isSome = true ↔ ∃ p, s (.row pk) = some (v, p)

theorem opWrites_inv (s : State Key Val) (o : RowOp) (h : IndexInv s) :
    IndexInv (apply s (opWrites s o)) := by
  intro v q
  have hq := h v q
  cases o with
  | upsert pk c p =>
    cases hr : s (.row pk) with
    | none =>
      simp only [opWrites, unindex, hr, List.nil_append, apply, List.foldl_cons, List.foldl_nil]
      by_cases hpk : pk = q
      · subst hpk
        have hn : ∀ v', (s (.ix v' pk)).isSome = false := by
          intro v'
          cases hs : s (.ix v' pk) with
          | none => rfl
          | some _ => have := (h v' pk).1 (by simp [hs]); simp [hr] at this
        by_cases hv : c = v
        · subst hv; simp
        · simp [hv, hn v]
      · simp [hpk, hq]
    | some old =>
      obtain ⟨c0, p0⟩ := old
      simp only [opWrites, unindex, hr, apply, List.cons_append, List.nil_append, List.foldl_cons,
        List.foldl_nil]
      by_cases hpk : pk = q
      · subst hpk
        by_cases hv : c = v
        · subst hv; simp
        · by_cases hv0 : c0 = v
          · subst hv0; simp [hv]
          · have : (s (.ix v pk)).isSome = false := by
              cases hs : s (.ix v pk) with
              | none => rfl
              | some _ =>
                obtain ⟨_, hp⟩ := (h v pk).1 (by simp [hs])
                rw [hr] at hp
                simp at hp
                exact absurd hp.1 hv0
            simp [hv, hv0, this]
      · simp [hpk, hq]
  | delete pk =>
    cases hr : s (.row pk) with
    | none =>
      simp only [opWrites, unindex, hr, List.nil_append, apply, List.foldl_cons, List.foldl_nil]
      by_cases hpk : pk = q
      · subst hpk
        simp only [↓reduceIte, reduceCtorEq, exists_false, iff_false]
        intro hs
        have := (h v pk).1 (by simpa using hs)
        simp [hr] at this
      · simp [hpk, hq]
    | some old =>
      obtain ⟨c0, p0⟩ := old
      simp only [opWrites, unindex, hr, apply, List.cons_append, List.nil_append, List.foldl_cons,
        List.foldl_nil]
      by_cases hpk : pk = q
      · subst hpk
        by_cases hv0 : c0 = v
        · subst hv0; simp
        · have : (s (.ix v pk)).isSome = false := by
            cases hs : s (.ix v pk) with
            | none => rfl
            | some _ =>
              obtain ⟨_, hp⟩ := (h v pk).1 (by simp [hs])
              rw [hr] at hp
              simp at hp
              exact absurd hp.1 hv0
          simp [hv0, this]
      · simp [hpk, hq]

theorem opsWrites_inv (os : List RowOp) (s : State Key Val) (h : IndexInv s) :
    IndexInv (apply s (opsWrites s os)) := by
  induction os generalizing s with
  | nil => exact h
  | cons o os ih =>
    simp only [opsWrites, apply_append]
    exact ih _ (opWrites_inv s o h)

/-- At every version, an index entry exists exactly when its row exists with that value. -/
theorem index_consistent (window : Option Nat) (txs : List (Iso × Nat × List RowOp)) (v : Nat) :
    IndexInv (stateAt (runLog window (txs.map fun t => rowTxn t.1 t.2.1 t.2.2)) v) := by
  apply invariant_every_version
  · intro x pk; simp [State.empty]
  · intro t ht
    simp only [List.mem_map] at ht
    obtain ⟨tx, _, rfl⟩ := ht
    exact rowTxn_covered _ _ _
  · intro t ht s hs
    simp only [List.mem_map] at ht
    obtain ⟨tx, _, rfl⟩ := ht
    exact opsWrites_inv _ s hs

/-- Index entries ⊆ table: an index entry points to a row with its value at the same version. -/
theorem index_sub_table (window : Option Nat) (txs : List (Iso × Nat × List RowOp)) (v x pk : Nat)
    (h : (stateAt (runLog window (txs.map fun t => rowTxn t.1 t.2.1 t.2.2)) v (.ix x pk)).isSome) :
    ∃ p, stateAt (runLog window (txs.map fun t => rowTxn t.1 t.2.1 t.2.2)) v (.row pk) = some (x, p) :=
  (index_consistent window txs v x pk).1 h

end Wvlet.Oltp.Index
