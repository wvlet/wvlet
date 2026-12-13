/-
Licensed under the Apache License, Version 2.0.

Group commit in L-Store (plans/2026-12-01-log-structured-catalog.md, "Commit path" and "Catalog
operations"), over a catalog of three relations: tables (id ↦ schema and name), files (id ↦ table
id), and schemas (id ↦ name). A table's schema is `none` for the implicit `main` schema, which has
no row, or the id of the `createSchema` that made it (plans/2026-12-13-lstore-schemas.md).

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
  replaying records 1..N (the visibility theorem `read_replay`, for every relation).
- `commit_scoped`: every visible table is in `main` or in a visible schema after any commit, which
  is why `dropSchema` rejects a schema that still has a table.
-/
import WvletFormal.LogCatalog.Visibility

namespace Wvlet.LogCatalog

/-- `(seq, transaction, ordinal)` -/
abbrev Id := Nat × Nat × Nat

/-- A table's schema: `none` is the implicit `main`, `some s` the schema created with id `s`. -/
abbrev Sch := Option Id

/--
A catalog operation. Drop, rename, and append refer to a table by id; a rename names the table's
schema too, so it may move the table. The schema operations refer to a schema by id.
-/
inductive Op where
  | create (s : Sch) (name : String)
  | drop (t : Id)
  | rename (t : Id) (s : Sch) (name : String)
  | append (t : Id)
  | createSchema (name : String)
  | dropSchema (s : Id)
  | renameSchema (s : Id) (name : String)
  deriving Repr, DecidableEq

/-- A transaction: its operations commit together or not at all. -/
abbrev Tx := List Op

structure Cat where
  tables : Snap Id (Sch × String)
  files : Snap Id Id
  schemas : Snap Id String
  deriving Repr

def Cat.empty : Cat := ⟨[], [], []⟩

/-- The table is visible. -/
def Cat.visible (c : Cat) (t : Id) : Bool := c.tables.any fun p => p.1 == t

/-- The schema is `main` or visible. -/
def Cat.live (c : Cat) : Sch → Bool
  | none => true
  | some s => c.schemas.any fun p => p.1 == s

/-- No visible table of the schema has the name. -/
def Cat.free (c : Cat) (s : Sch) (n : String) : Bool := !c.tables.any fun p => p.2 == (s, n)

/-- Schema names a user can't create: the default schema's label and the consumer's own. -/
def reserved (n : String) : Bool :=
  n.isEmpty || n.startsWith "$" || ["main", "system", "information_schema"].contains n.toLower

/-- The name isn't reserved, and no visible schema has it, ignoring case. -/
def Cat.schemaFree (c : Cat) (n : String) : Bool :=
  !reserved n && !c.schemas.any fun p => p.2.toLower == n.toLower

/-- No visible table is in the schema. -/
def Cat.empty_ (c : Cat) (s : Id) : Bool := !c.tables.any fun p => p.2.1 == some s

/-- The condition of an operation at commit. -/
def valid (c : Cat) : Op → Bool
  | .create s n => c.live s && c.free s n
  | .drop t => c.visible t
  | .rename t s n => c.visible t && c.live s && c.free s n
  | .append t => c.visible t
  | .createSchema n => c.schemaFree n
  | .dropSchema s => c.live (some s) && c.empty_ s
  | .renameSchema s n => c.live (some s) && c.schemaFree n

/-- The relation operations of a catalog operation with id `i`. -/
def lowerT (i : Id) : Op → Batch Id (Sch × String)
  | .create s n => [.put i (s, n)]
  | .drop t => [.del t]
  | .rename t s n => [.upd t (s, n)]
  | _ => []

def lowerF (i : Id) : Op → Batch Id Id
  | .append t => [.put i t]
  | _ => []

def lowerS (i : Id) : Op → Batch Id String
  | .createSchema n => [.put i n]
  | .dropSchema s => [.del s]
  | .renameSchema s n => [.upd s n]
  | _ => []

def applyOp (c : Cat) (i : Id) (op : Op) : Cat :=
  ⟨applyBatchS c.tables (lowerT i op), applyBatchS c.files (lowerF i op),
    applyBatchS c.schemas (lowerS i op)⟩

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

/-! ### Schemas -/

/-- Every visible table is in `main` or in a visible schema. -/
def Cat.scoped (c : Cat) : Prop := ∀ p ∈ c.tables, c.live p.2.1 = true

theorem live_of_keys (c c' : Cat)
    (h : ∀ j, (c.schemas.any fun p => p.1 == j) = true → (c'.schemas.any fun p => p.1 == j) = true)
    (s : Sch) (hs : c.live s = true) : c'.live s = true := by
  cases s with
  | none => rfl
  | some j => exact h j hs

theorem applyOp_scoped (c : Cat) (i : Id) (op : Op) (hc : c.scoped) (hv : valid c op = true) :
    (applyOp c i op).scoped := by
  intro p hp
  cases op with
  | create s n =>
    simp only [valid, Bool.and_eq_true] at hv
    simp only [applyOp, lowerT, lowerS, applyBatchS, List.foldl, applyS, List.mem_append,
      List.mem_singleton] at hp ⊢
    rcases hp with hp | hp
    · exact hc p hp
    · subst hp; exact hv.1
  | drop t =>
    simp only [applyOp, lowerT, lowerS, applyBatchS, List.foldl, applyS, List.mem_filter] at hp ⊢
    exact hc p hp.1
  | rename t s n =>
    simp only [valid, Bool.and_eq_true] at hv
    simp only [applyOp, lowerT, lowerS, applyBatchS, List.foldl, applyS] at hp ⊢
    split at hp
    · simp only [List.mem_append, List.mem_filter, List.mem_singleton] at hp
      rcases hp with hp | hp
      · exact hc p hp.1
      · subst hp; exact hv.1.2
    · exact hc p hp
  | append t =>
    simp only [applyOp, lowerT, lowerS, applyBatchS, List.foldl] at hp ⊢
    exact hc p hp
  | createSchema n =>
    simp only [applyOp, lowerT, lowerS, applyBatchS, List.foldl, applyS] at hp ⊢
    refine live_of_keys c _ (fun j hj => ?_) _ (hc p hp)
    simp only [List.any_append, hj, Bool.true_or]
  | dropSchema s =>
    simp only [valid, Bool.and_eq_true, Cat.empty_, Bool.not_eq_true', List.any_eq_false] at hv
    simp only [applyOp, lowerT, lowerS, applyBatchS, List.foldl, applyS] at hp ⊢
    have hl := hc p hp
    cases hq : p.2.1 with
    | none => rfl
    | some j =>
      rw [hq] at hl
      have hne : j ≠ s := fun e => by
        subst e; exact absurd (by simp [hq]) (hv.2 p hp)
      simp only [Cat.live, List.any_eq_true, beq_iff_eq] at hl ⊢
      obtain ⟨q, hq1, hq2⟩ := hl
      exact ⟨q, List.mem_filter.mpr ⟨hq1, by simp [hq2, hne]⟩, hq2⟩
  | renameSchema s n =>
    simp only [valid, Bool.and_eq_true, Cat.live] at hv
    simp only [applyOp, lowerT, lowerS, applyBatchS, List.foldl, applyS, hv.1, ↓reduceIte] at hp ⊢
    refine live_of_keys c _ (fun j hj => ?_) _ (hc p hp)
    by_cases e : j = s
    · subst e; simp
    · simp only [List.any_eq_true, beq_iff_eq] at hj ⊢
      obtain ⟨q, hq1, hq2⟩ := hj
      exact ⟨q, List.mem_append_left _ (List.mem_filter.mpr ⟨hq1, by simp [hq2, e]⟩), hq2⟩

theorem applyTx_scoped (c : Cat) (seq tx ord : Nat) (ops : Tx) (hc : c.scoped)
    (hv : validTx c seq tx ord ops = true) : (applyTx c seq tx ord ops).scoped := by
  induction ops generalizing c ord with
  | nil => exact hc
  | cons op ops ih =>
    simp only [validTx, Bool.and_eq_true] at hv
    exact ih _ _ (applyOp_scoped c _ op hc hv.1) hv.2

theorem serial_scoped (c : Cat) (seq n : Nat) (txs : List Tx) (hc : c.scoped) :
    (serial c seq n txs).scoped := by
  induction txs generalizing c n with
  | nil => exact hc
  | cons tx txs ih =>
    simp only [serial]
    split
    · rename_i h; exact ih _ _ (applyTx_scoped c seq n 0 tx hc h)
    · exact ih _ _ hc

/--
After the committer's record is replayed, every visible table is in `main` or in a visible schema:
`dropSchema` rejects a schema with a table, and a create or rename rejects a schema that isn't
visible.
-/
theorem commit_scoped (c : Cat) (seq n : Nat) (txs : List Tx) (hc : c.scoped) :
    (replayRecord c seq n (validateBatch c seq n txs)).scoped := by
  rw [commit_eq_serial]
  exact serial_scoped c seq n txs hc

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
    applyOp c i (.append t) = ⟨c.tables, c.files ++ [(i, t)], c.schemas⟩ := rfl

theorem applyTx_append (c : Cat) (seq tx ord : Nat) (ops : Tx) (h : appendOnly ops = true) :
    (applyTx c seq tx ord ops).tables = c.tables ∧
      (applyTx c seq tx ord ops).schemas = c.schemas ∧
      ((applyTx c seq tx ord ops).files.map Prod.snd) = c.files.map Prod.snd ++ targets ops := by
  induction ops generalizing c ord with
  | nil => simp [applyTx, targets]
  | cons op ops ih =>
    cases op with
    | append t =>
      simp only [appendOnly, List.all_cons, isAppend, Bool.true_and] at h
      have := ih ⟨c.tables, c.files ++ [((seq, tx, ord), t)], c.schemas⟩ (ord + 1) h
      simp only [applyTx, applyOp_append]
      refine ⟨this.1, this.2.1, ?_⟩
      rw [this.2.2]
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
    · rw [(tb _ _).2.2, (ta _ _).2.2, (ta _ _).2.2, (tb _ _).2.2, List.append_assoc,
        List.append_assoc]
      exact List.Perm.append_left _ List.perm_append_comm

/-! ### The versioned catalog -/

/-- The batches of the three relations: tables, files, and schemas. -/
abbrev Lowered := Batch Id (Sch × String) × Batch Id Id × Batch Id String

/-- The relation operations of a transaction, then of a record, at `seq`. -/
def lowerTx (seq tx : Nat) : Nat → Tx → Lowered
  | _, [] => ([], [], [])
  | ord, op :: ops =>
    let rest := lowerTx seq tx (ord + 1) ops
    (lowerT (seq, tx, ord) op ++ rest.1, lowerF (seq, tx, ord) op ++ rest.2.1,
      lowerS (seq, tx, ord) op ++ rest.2.2)

def lowerRecord (seq n : Nat) : List Tx → Lowered
  | [] => ([], [], [])
  | tx :: txs =>
    let a := lowerTx seq n 0 tx
    let rest := lowerRecord seq (n + 1) txs
    (a.1 ++ rest.1, a.2.1 ++ rest.2.1, a.2.2 ++ rest.2.2)

/-- Records of the log after `seq`, lowered to the three relations' batches. -/
def lowerLog : Nat → List (List Tx) →
    List (Batch Id (Sch × String)) × List (Batch Id Id) × List (Batch Id String)
  | _, [] => ([], [], [])
  | seq, r :: rs =>
    let b := lowerRecord (seq + 1) 0 r
    let rest := lowerLog (seq + 1) rs
    (b.1 :: rest.1, b.2.1 :: rest.2.1, b.2.2 :: rest.2.2)

/-- Replay records after `seq`: record k is replayed at seq k. -/
def replayLog : Nat → Cat → List (List Tx) → Cat
  | _, c, [] => c
  | seq, c, r :: rs => replayLog (seq + 1) (replayRecord c (seq + 1) 0 r) rs

/-- The versioned catalog of a log of records. -/
def versioned (log : List (List Tx)) :
    List (Row Id (Sch × String)) × List (Row Id Id) × List (Row Id String) :=
  let l := lowerLog 0 log
  (replayV l.1, replayV l.2.1, replayV l.2.2)

def readCat (v : List (Row Id (Sch × String)) × List (Row Id Id) × List (Row Id String)) (N : Nat) :
    Cat :=
  ⟨read v.1 N, read v.2.1 N, read v.2.2 N⟩

theorem applyBatchS_append {K V : Type} [DecidableEq K] (s : Snap K V) (a b : Batch K V) :
    applyBatchS s (a ++ b) = applyBatchS (applyBatchS s a) b := by
  simp [applyBatchS, List.foldl_append]

theorem applyTx_lower (c : Cat) (seq tx ord : Nat) (ops : Tx) :
    applyTx c seq tx ord ops =
      ⟨applyBatchS c.tables (lowerTx seq tx ord ops).1,
        applyBatchS c.files (lowerTx seq tx ord ops).2.1,
        applyBatchS c.schemas (lowerTx seq tx ord ops).2.2⟩ := by
  induction ops generalizing c ord with
  | nil => rfl
  | cons op ops ih =>
    simp only [applyTx, lowerTx, applyBatchS_append]
    rw [ih]
    rfl

theorem replayRecord_lower (c : Cat) (seq n : Nat) (r : List Tx) :
    replayRecord c seq n r =
      ⟨applyBatchS c.tables (lowerRecord seq n r).1,
        applyBatchS c.files (lowerRecord seq n r).2.1,
        applyBatchS c.schemas (lowerRecord seq n r).2.2⟩ := by
  induction r generalizing c n with
  | nil => rfl
  | cons tx txs ih =>
    simp only [replayRecord, lowerRecord, applyBatchS_append]
    rw [ih, applyTx_lower]

theorem replayLog_lower (seq : Nat) (c : Cat) (log : List (List Tx)) :
    replayLog seq c log =
      ⟨replayS c.tables (lowerLog seq log).1, replayS c.files (lowerLog seq log).2.1,
        replayS c.schemas (lowerLog seq log).2.2⟩ := by
  induction log generalizing seq c with
  | nil => rfl
  | cons r rs ih =>
    simp only [replayLog, lowerLog]
    rw [ih, replayRecord_lower]
    rfl

theorem lowerLog_take (seq N : Nat) (log : List (List Tx)) :
    lowerLog seq (log.take N) =
      ((lowerLog seq log).1.take N, (lowerLog seq log).2.1.take N,
        (lowerLog seq log).2.2.take N) := by
  induction log generalizing seq N with
  | nil => simp [lowerLog]
  | cons r rs ih =>
    cases N with
    | zero => simp [lowerLog]
    | succ N => simp [lowerLog, ih]

/--
A read at N of the versioned catalog equals the catalog after replaying records 1..N: create,
drop, rename, recreate of a name, appends, and schema changes, as committed by the group committer.
-/
theorem catalog_read_replay (log : List (List Tx)) (N : Nat) :
    readCat (versioned log) N = replayLog 0 Cat.empty (log.take N) := by
  rw [replayLog_lower, lowerLog_take]
  simp only [readCat, versioned, Cat.empty, read_replay]

end Wvlet.LogCatalog
