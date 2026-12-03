/-
Licensed under the Apache License, Version 2.0.

Group commit in L-Store (plans/2026-12-01-log-structured-catalog.md, "Commit path" and "Catalog
operations"), over a catalog of two relations: tables (id ↦ name) and files (id ↦ table id).

A transaction is a list of operations, checked one by one against the state with its earlier
operations applied, and accepted or rejected as a whole. A new table or file gets the id
`(seq, transaction, ordinal)`, where the transaction is its position among the accepted
transactions of the batch, so ids never depend on the layout or on rejected transactions.

The committer drains waiting transactions into one batch: it validates each one against the state
at seq - 1 plus the transactions it accepted before it (`validateBatch`), and writes only the
accepted ones to `log/<seq>`. A follower replays that record without validating
(`replayRecord`): replay never decides anything.

- `commit_eq_serial`: replaying the record gives the state of committing the transactions one by
  one, each validated against the state its predecessors left.
- `record_valid`: every transaction of the record passes validation against the state its
  predecessors in the record left, so a follower re-validating would accept them all.
- `appends_commute`: of two transactions of appends only, each is accepted after the other exactly
  when it is accepted alone, and both orders give the same tables and the same number of files per
  table (file ids follow the order).
- `catalog_read_replay`: the versioned rows of a log of records, read at N, give the catalog after
  replaying records 1..N (the visibility theorem `read_replay`, for both relations).
-/
import WvletFormal.LogCatalog.Visibility

namespace Wvlet.LogCatalog

/-- `(seq, transaction, ordinal)` -/
abbrev Id := Nat × Nat × Nat

/-- A catalog operation. Drop, rename, and append refer to a table by id. -/
inductive Op where
  | create (name : String)
  | drop (t : Id)
  | rename (t : Id) (name : String)
  | append (t : Id)
  deriving Repr, DecidableEq

/-- A transaction: its operations commit together or not at all. -/
abbrev Tx := List Op

structure Cat where
  tables : Snap Id String
  files : Snap Id Id
  deriving Repr

def Cat.empty : Cat := ⟨[], []⟩

/-- The table is visible. -/
def Cat.visible (c : Cat) (t : Id) : Bool := c.tables.any fun p => p.1 == t

/-- No visible table has the name. -/
def Cat.free (c : Cat) (n : String) : Bool := !c.tables.any fun p => p.2 == n

/-- The condition of an operation at commit. -/
def valid (c : Cat) : Op → Bool
  | .create n => c.free n
  | .drop t => c.visible t
  | .rename t n => c.visible t && c.free n
  | .append t => c.visible t

/-- The relation operations of a catalog operation with id `i`. -/
def lowerT (i : Id) : Op → Batch Id String
  | .create n => [.put i n]
  | .drop t => [.del t]
  | .rename t n => [.upd t n]
  | .append _ => []

def lowerF (i : Id) : Op → Batch Id Id
  | .append t => [.put i t]
  | _ => []

def applyOp (c : Cat) (i : Id) (op : Op) : Cat :=
  ⟨applyBatchS c.tables (lowerT i op), applyBatchS c.files (lowerF i op)⟩

/-- Apply the operations of transaction `tx` from ordinal `ord`, without checking them. -/
def applyTx (c : Cat) (seq tx : Nat) : Nat → Tx → Cat
  | _, [] => c
  | ord, op :: ops => applyTx (applyOp c (seq, tx, ord) op) seq tx (ord + 1) ops

/-- Every operation of the transaction passes against the state its earlier operations left. -/
def validTx (c : Cat) (seq tx : Nat) : Nat → Tx → Bool
  | _, [] => true
  | ord, op :: ops => valid c op && validTx (applyOp c (seq, tx, ord) op) seq tx (ord + 1) ops

/-- Commit transactions one at a time at `seq`; `n` transactions are accepted so far. -/
def serial (c : Cat) (seq n : Nat) : List Tx → Cat
  | [] => c
  | tx :: txs =>
    if validTx c seq n 0 tx then serial (applyTx c seq n 0 tx) seq (n + 1) txs
    else serial c seq n txs

/-- The committer: the record of the accepted transactions, in order. -/
def validateBatch (c : Cat) (seq n : Nat) : List Tx → List Tx
  | [] => []
  | tx :: txs =>
    if validTx c seq n 0 tx then tx :: validateBatch (applyTx c seq n 0 tx) seq (n + 1) txs
    else validateBatch c seq n txs

/-- A follower: replay a record without validating it. -/
def replayRecord (c : Cat) (seq n : Nat) : List Tx → Cat
  | [] => c
  | tx :: txs => replayRecord (applyTx c seq n 0 tx) seq (n + 1) txs

/-- Every transaction of the record passes against the state its predecessors left. -/
def recordValid (c : Cat) (seq n : Nat) : List Tx → Prop
  | [] => True
  | tx :: txs => validTx c seq n 0 tx = true ∧ recordValid (applyTx c seq n 0 tx) seq (n + 1) txs

theorem commit_eq_serial (c : Cat) (seq n : Nat) (txs : List Tx) :
    replayRecord c seq n (validateBatch c seq n txs) = serial c seq n txs := by
  induction txs generalizing c n with
  | nil => rfl
  | cons tx txs ih =>
    simp only [validateBatch, serial]
    split
    · simp only [replayRecord]; exact ih _ _
    · exact ih _ _

theorem record_valid (c : Cat) (seq n : Nat) (txs : List Tx) :
    recordValid c seq n (validateBatch c seq n txs) := by
  induction txs generalizing c n with
  | nil => trivial
  | cons tx txs ih =>
    simp only [validateBatch]
    split
    · rename_i h
      exact ⟨h, ih _ _⟩
    · exact ih _ _

/-! ### Appends commute -/

def isAppend : Op → Bool
  | .append _ => true
  | _ => false

def appendOnly (tx : Tx) : Bool := tx.all isAppend

/-- The tables an append-only transaction appends to. -/
def targets : Tx → List Id
  | [] => []
  | .append t :: ops => t :: targets ops
  | _ :: ops => targets ops

theorem applyOp_append (c : Cat) (i t : Id) :
    applyOp c i (.append t) = ⟨c.tables, c.files ++ [(i, t)]⟩ := rfl

theorem applyTx_append (c : Cat) (seq tx ord : Nat) (ops : Tx) (h : appendOnly ops = true) :
    (applyTx c seq tx ord ops).tables = c.tables ∧
      ((applyTx c seq tx ord ops).files.map Prod.snd) = c.files.map Prod.snd ++ targets ops := by
  induction ops generalizing c ord with
  | nil => simp [applyTx, targets]
  | cons op ops ih =>
    cases op with
    | append t =>
      simp only [appendOnly, List.all_cons, isAppend, Bool.true_and] at h
      have := ih ⟨c.tables, c.files ++ [((seq, tx, ord), t)]⟩ (ord + 1) h
      simp only [applyTx, applyOp_append]
      refine ⟨this.1, ?_⟩
      rw [this.2]
      simp [targets]
    | _ => simp [appendOnly, isAppend] at h

theorem validTx_append (c : Cat) (seq tx ord : Nat) (ops : Tx) (h : appendOnly ops = true) :
    validTx c seq tx ord ops = (targets ops).all c.visible := by
  induction ops generalizing c ord with
  | nil => rfl
  | cons op ops ih =>
    cases op with
    | append t =>
      simp only [appendOnly, List.all_cons, isAppend, Bool.true_and] at h
      simp only [validTx, applyOp_append, valid, targets, List.all_cons]
      rw [ih _ _ h]
      rfl
    | _ => simp [appendOnly, isAppend] at h

/--
Two transactions of appends only commute: each is accepted after the other exactly when it is
accepted alone, and both orders give the same tables and the same number of files per table.
-/
theorem appends_commute (c : Cat) (seq n : Nat) (a b : Tx) (ha : appendOnly a = true)
    (hb : appendOnly b = true) :
    let ab := serial c seq n [a, b]
    let ba := serial c seq n [b, a]
    validTx (applyTx c seq n 0 a) seq (n + 1) 0 b = validTx c seq n 0 b ∧
      validTx (applyTx c seq n 0 b) seq (n + 1) 0 a = validTx c seq n 0 a ∧
      ab.tables = ba.tables ∧ (ab.files.map Prod.snd).Perm (ba.files.map Prod.snd) := by
  have vis : ∀ c' : Cat, c'.tables = c.tables → c'.visible = c.visible := fun c' h => by
    funext t
    simp [Cat.visible, h]
  have va : ∀ c' : Cat, c'.tables = c.tables → ∀ m, validTx c' seq m 0 a = validTx c seq n 0 a :=
    fun c' h m => by rw [validTx_append _ _ _ _ _ ha, validTx_append _ _ _ _ _ ha, vis c' h]
  have vb : ∀ c' : Cat, c'.tables = c.tables → ∀ m, validTx c' seq m 0 b = validTx c seq n 0 b :=
    fun c' h m => by rw [validTx_append _ _ _ _ _ hb, validTx_append _ _ _ _ _ hb, vis c' h]
  have ta (c' : Cat) (m : Nat) := applyTx_append c' seq m 0 a ha
  have tb (c' : Cat) (m : Nat) := applyTx_append c' seq m 0 b hb
  have hab := vb _ (ta c n).1 (n + 1)
  have hba := va _ (tb c n).1 (n + 1)
  refine ⟨hab, hba, ?_⟩
  simp only [serial, hab, hba]
  cases hva : validTx c seq n 0 a <;> cases hvb : validTx c seq n 0 b <;>
    simp only [Bool.false_eq_true, ↓reduceIte]
  · exact ⟨trivial, List.Perm.refl _⟩
  · exact ⟨trivial, List.Perm.refl _⟩
  · exact ⟨trivial, List.Perm.refl _⟩
  · refine ⟨?_, ?_⟩
    · rw [(tb _ _).1, (ta _ _).1, (ta _ _).1, (tb _ _).1]
    · rw [(tb _ _).2, (ta _ _).2, (ta _ _).2, (tb _ _).2, List.append_assoc, List.append_assoc]
      exact List.Perm.append_left _ List.perm_append_comm

/-! ### The versioned catalog -/

/-- The relation operations of a transaction, then of a record, at `seq`. -/
def lowerTx (seq tx : Nat) : Nat → Tx → Batch Id String × Batch Id Id
  | _, [] => ([], [])
  | ord, op :: ops =>
    let rest := lowerTx seq tx (ord + 1) ops
    (lowerT (seq, tx, ord) op ++ rest.1, lowerF (seq, tx, ord) op ++ rest.2)

def lowerRecord (seq n : Nat) : List Tx → Batch Id String × Batch Id Id
  | [] => ([], [])
  | tx :: txs =>
    let a := lowerTx seq n 0 tx
    let rest := lowerRecord seq (n + 1) txs
    (a.1 ++ rest.1, a.2 ++ rest.2)

/-- Records of the log after `seq`, lowered to the two relations' batches. -/
def lowerLog : Nat → List (List Tx) → List (Batch Id String) × List (Batch Id Id)
  | _, [] => ([], [])
  | seq, r :: rs =>
    let b := lowerRecord (seq + 1) 0 r
    let rest := lowerLog (seq + 1) rs
    (b.1 :: rest.1, b.2 :: rest.2)

/-- Replay records after `seq`: record k is replayed at seq k. -/
def replayLog : Nat → Cat → List (List Tx) → Cat
  | _, c, [] => c
  | seq, c, r :: rs => replayLog (seq + 1) (replayRecord c (seq + 1) 0 r) rs

/-- The versioned catalog of a log of records. -/
def versioned (log : List (List Tx)) : List (Row Id String) × List (Row Id Id) :=
  let l := lowerLog 0 log
  (replayV l.1, replayV l.2)

def readCat (v : List (Row Id String) × List (Row Id Id)) (N : Nat) : Cat :=
  ⟨read v.1 N, read v.2 N⟩

theorem applyBatchS_append {K V : Type} [DecidableEq K] (s : Snap K V) (a b : Batch K V) :
    applyBatchS s (a ++ b) = applyBatchS (applyBatchS s a) b := by
  simp [applyBatchS, List.foldl_append]

theorem applyTx_lower (c : Cat) (seq tx ord : Nat) (ops : Tx) :
    applyTx c seq tx ord ops =
      ⟨applyBatchS c.tables (lowerTx seq tx ord ops).1,
        applyBatchS c.files (lowerTx seq tx ord ops).2⟩ := by
  induction ops generalizing c ord with
  | nil => rfl
  | cons op ops ih =>
    simp only [applyTx, lowerTx, applyBatchS_append]
    rw [ih]
    rfl

theorem replayRecord_lower (c : Cat) (seq n : Nat) (r : List Tx) :
    replayRecord c seq n r =
      ⟨applyBatchS c.tables (lowerRecord seq n r).1,
        applyBatchS c.files (lowerRecord seq n r).2⟩ := by
  induction r generalizing c n with
  | nil => rfl
  | cons tx txs ih =>
    simp only [replayRecord, lowerRecord, applyBatchS_append]
    rw [ih, applyTx_lower]

theorem replayLog_lower (seq : Nat) (c : Cat) (log : List (List Tx)) :
    replayLog seq c log =
      ⟨replayS c.tables (lowerLog seq log).1, replayS c.files (lowerLog seq log).2⟩ := by
  induction log generalizing seq c with
  | nil => rfl
  | cons r rs ih =>
    simp only [replayLog, lowerLog]
    rw [ih, replayRecord_lower]
    rfl

theorem lowerLog_take (seq N : Nat) (log : List (List Tx)) :
    lowerLog seq (log.take N) = ((lowerLog seq log).1.take N, (lowerLog seq log).2.take N) := by
  induction log generalizing seq N with
  | nil => simp [lowerLog]
  | cons r rs ih =>
    cases N with
    | zero => simp [lowerLog]
    | succ N => simp [lowerLog, ih]

/--
A read at N of the versioned catalog equals the catalog after replaying records 1..N: create,
drop, rename, recreate of a name, and appends, as committed by the group committer.
-/
theorem catalog_read_replay (log : List (List Tx)) (N : Nat) :
    readCat (versioned log) N = replayLog 0 Cat.empty (log.take N) := by
  rw [replayLog_lower, lowerLog_take]
  simp only [readCat, versioned, Cat.empty, read_replay]

end Wvlet.LogCatalog
