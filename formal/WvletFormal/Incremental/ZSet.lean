/-
Licensed under the Apache License, Version 2.0.

The Z-set algebra of incremental models (DBSP, VLDB '23), as `wvlet build` uses it for
`materialized: 'incremental'` models.

A Z-set is a list of rows with integer weights: a row's weight is the sum of the weights of its
entries, so an insert is +1, a delete is −1, and entries of the same row may be merged or split
without changing the Z-set (`weight`). A bag (a table's rows) is the Z-set of weight +1 per row
(`ofBag`).

A linear query (`Query`: scans of numbered sources, filters, projections, `union all`) maps bags
to bags (`eval`) and Z-sets to Z-sets (`evalZ`), entry by entry. Linear operators are their own
incremental version, so the change of a model is its query evaluated over the change of its
sources (`delta_correct`):

- The change of a source between two versions is its file diff: the rows of the files the newer
  version added with +1, and the rows of the files it retired with −1 (`change`). A file never
  changes once written, so files with the same id are equal, and the diff splits both versions
  into the kept files plus the retired or added ones (`diff_split`). A compaction retires files and
  adds a file of the same rows: its rows cancel.
- An upstream model built in the same build passes its own change to the models that read it.
  Substituting the upstream's query for its scan (`subst`) commutes with evaluation (`eval_subst`,
  `evalZ_subst`): the chain rule (Q₂ ∘ Q₁)^Δ = Q₂^Δ ∘ Q₁^Δ.
- The build evaluates the query over the inserted and the deleted rows separately and cancels
  rows the two share. Rows common to both sides change nothing (`cancel_correct`).

A model's table is updated by applying the consolidated change (`apply`): a row of positive net
weight w is inserted w times, and one of negative net weight −w deletes w copies matched by the
whole row (NULL matches NULL, as rows here are compared by value). When the table holds fewer
copies than a delete removes, the change set is wrong and the apply fails (`none`) instead of
leaving an undefined result. `apply_count`: a successful apply adds each row's net weight to its
count, so applying the delta to a table equal to the query's old result gives the query's new
result: an incremental refresh equals a full rebuild (`refresh_correct`). `apply_some`: the apply
fails only when some row's count would go below zero.

The change feed of a table (`changes`) reads the same diff per transaction, each against the
files live before it, those of earlier transactions of its batch included (`txChange`). The
changes of a sequence of transactions carry the rows at `a` to the rows at `b`
(`changes_compose`) and sum to the one diff of the two versions (`changes_net`); a compaction
contributes nothing (`rewrite_change_zero`); consolidating each transaction on its own keeps the
sum (`consolidate_each`); and pairing a transaction's deletes and inserts of one key into updates
keeps its Z-set and pairs one to one (`pairByKey_weight`, `pairByKey_one_to_one`).

Across schema changes, a file keeps the columns of the schema version it was written at, and
`changes` reads every file in the columns of the range's last version, mapping each row by column
id (`readFile`). Any such per-file read keeps the files comparable, so the changes of the read
files compose to the read rows at `b` and sum to the net form (`changes_compose_read`,
`changes_net_read`); a transaction that changes only the schema has no rows
(`schema_only_zero`); a rewrite whose output reads as its input has none either
(`rewrite_read_zero`); and a restore, a retire of every file and an add of the restored
version's files, contributes the restored rows minus the rows before it (`restore_change`).
-/

namespace Wvlet.Incremental

/-- Rows with integer weights. -/
abbrev ZSet (α : Type) := List (α × Int)

section ZSet

variable {α : Type} [DecidableEq α]

/-- The weight of row `b`: the sum of the weights of its entries. -/
def weight (b : α) : ZSet α → Int
  | [] => 0
  | (a, w) :: z => (if a = b then w else 0) + weight b z

/-- A bag as a Z-set: weight +1 per row. -/
def ofBag (xs : List α) : ZSet α := xs.map fun a => (a, 1)

/-- The negated Z-set. -/
def neg (z : ZSet α) : ZSet α := z.map fun e => (e.1, -e.2)

theorem weight_append (b : α) (x y : ZSet α) : weight b (x ++ y) = weight b x + weight b y := by
  induction x with
  | nil => simp [weight]
  | cons e x ih => obtain ⟨a, w⟩ := e; simp [weight, ih]; omega

theorem weight_neg (b : α) (z : ZSet α) : weight b (neg z) = - weight b z := by
  induction z with
  | nil => simp [neg, weight]
  | cons e z ih =>
    obtain ⟨a, w⟩ := e
    simp only [neg, List.map_cons, weight] at ih ⊢
    rw [ih]; split <;> omega

theorem weight_ofBag (b : α) (xs : List α) : weight b (ofBag xs) = xs.count b := by
  induction xs with
  | nil => simp [ofBag, weight]
  | cons a xs ih =>
    simp only [ofBag, List.map_cons, weight, List.count_cons] at ih ⊢
    rw [ih]; by_cases h : a = b <;> simp [h]; omega

/-- Reordering the entries keeps every weight. -/
theorem weight_perm (b : α) {x y : ZSet α} (h : x.Perm y) : weight b x = weight b y := by
  induction h with
  | nil => rfl
  | cons e _ ih => obtain ⟨a, w⟩ := e; simp [weight, ih]
  | swap e f z => obtain ⟨a, w⟩ := e; obtain ⟨c, v⟩ := f; simp [weight]; omega
  | trans _ _ ih₁ ih₂ => rw [ih₁, ih₂]

theorem weight_cancel (b : α) (z : ZSet α) : weight b (z ++ neg z) = 0 := by
  rw [weight_append, weight_neg]; omega

end ZSet

/-- Linear queries over numbered sources. -/
inductive Query (α : Type) where
  | scan (s : Nat)
  | filter (p : α → Bool) (q : Query α)
  | project (f : α → α) (q : Query α)
  | unionAll (l r : Query α)
  | empty

namespace Query

variable {α : Type}

/-- The query over bags: a table's rows. -/
def eval (env : Nat → List α) : Query α → List α
  | scan s => env s
  | filter p q => (eval env q).filter p
  | project f q => (eval env q).map f
  | unionAll l r => eval env l ++ eval env r
  | empty => []

/-- The query over Z-sets: entry by entry, keeping each entry's weight. -/
def evalZ (env : Nat → ZSet α) : Query α → ZSet α
  | scan s => env s
  | filter p q => (evalZ env q).filter fun e => p e.1
  | project f q => (evalZ env q).map fun e => (f e.1, e.2)
  | unionAll l r => evalZ env l ++ evalZ env r
  | empty => []

/-- The query with every scan of source `u` replaced by query `q₁`. -/
def subst (u : Nat) (q₁ : Query α) : Query α → Query α
  | scan s => if s = u then q₁ else scan s
  | filter p q => filter p (subst u q₁ q)
  | project f q => project f (subst u q₁ q)
  | unionAll l r => unionAll (subst u q₁ l) (subst u q₁ r)
  | empty => empty

/-- The environment with source `u` bound to `v`. -/
def bind {β : Type} (env : Nat → β) (u : Nat) (v : β) : Nat → β := fun s =>
  if s = u then v else env s

/-- Over the bag's Z-set, the query gives the Z-set of its rows. -/
theorem evalZ_ofBag (env : Nat → List α) (q : Query α) :
    evalZ (fun s => ofBag (env s)) q = ofBag (eval env q) := by
  induction q with
  | scan s => rfl
  | filter p q ih =>
    simp only [evalZ, eval]; rw [ih]; simp only [ofBag, List.filter_map]; rfl
  | project f q ih => simp only [evalZ, eval]; rw [ih]; simp [ofBag]
  | unionAll l r ihl ihr => simp only [evalZ, eval]; rw [ihl, ihr]; simp [ofBag]
  | empty => rfl

private theorem perm_middle {β : Type} (a b c d : List β) :
    ((a ++ b) ++ (c ++ d)).Perm ((a ++ c) ++ (b ++ d)) := by
  simp only [List.append_assoc]
  apply List.Perm.append_left
  rw [← List.append_assoc, ← List.append_assoc]
  exact List.Perm.append_right _ List.perm_append_comm

/-- Linearity: the query over the sum of two changes is the sum of the queries over each. -/
theorem evalZ_add (e₁ e₂ : Nat → ZSet α) (q : Query α) :
    (evalZ (fun s => e₁ s ++ e₂ s) q).Perm (evalZ e₁ q ++ evalZ e₂ q) := by
  induction q with
  | scan s => exact List.Perm.refl _
  | filter p q ih => simpa [evalZ, List.filter_append] using ih.filter _
  | project f q ih => simpa [evalZ, List.map_append] using ih.map _
  | unionAll l r ihl ihr => exact (ihl.append ihr).trans (perm_middle _ _ _ _)
  | empty => exact List.Perm.refl _

/-- Linearity: the query over a negated change is the negated query. -/
theorem evalZ_neg (env : Nat → ZSet α) (q : Query α) :
    evalZ (fun s => neg (env s)) q = neg (evalZ env q) := by
  induction q with
  | scan s => rfl
  | filter p q ih =>
    simp only [evalZ]; rw [ih]; simp only [neg, List.filter_map]; rfl
  | project f q ih => simp only [evalZ]; rw [ih]; simp [neg]
  | unionAll l r ihl ihr => simp only [evalZ]; rw [ihl, ihr]; simp [neg]
  | empty => rfl

/-- Reordering each source's entries reorders the query's. -/
theorem evalZ_perm (e₁ e₂ : Nat → ZSet α) (h : ∀ s, (e₁ s).Perm (e₂ s)) (q : Query α) :
    (evalZ e₁ q).Perm (evalZ e₂ q) := by
  induction q with
  | scan s => exact h s
  | filter p q ih => exact ih.filter _
  | project f q ih => exact ih.map _
  | unionAll l r ihl ihr => exact ihl.append ihr
  | empty => exact List.Perm.refl _

/-- The chain rule over bags: a query reading an upstream query's result. -/
theorem eval_subst (env : Nat → List α) (u : Nat) (q₁ q : Query α) :
    eval env (subst u q₁ q) = eval (bind env u (eval env q₁)) q := by
  induction q with
  | scan s => by_cases h : s = u <;> simp [subst, eval, bind, h]
  | filter p q ih => simp [subst, eval, ih]
  | project f q ih => simp [subst, eval, ih]
  | unionAll l r ihl ihr => simp [subst, eval, ihl, ihr]
  | empty => rfl

/--
The chain rule over changes, (Q₂ ∘ Q₁)^Δ = Q₂^Δ ∘ Q₁^Δ: a model reading an upstream model built in
the same build evaluates its query over the upstream's change.
-/
theorem evalZ_subst (env : Nat → ZSet α) (u : Nat) (q₁ q : Query α) :
    evalZ env (subst u q₁ q) = evalZ (bind env u (evalZ env q₁)) q := by
  induction q with
  | scan s => by_cases h : s = u <;> simp [subst, evalZ, bind, h]
  | filter p q ih => simp [subst, evalZ, ih]
  | project f q ih => simp [subst, evalZ, ih]
  | unionAll l r ihl ihr => simp [subst, evalZ, ihl, ihr]
  | empty => rfl

end Query

section Delta

open Query

variable {α : Type} [DecidableEq α]

/-- The change of a source: its added rows with +1 and its retired rows with −1. -/
def change (added retired : List α) : ZSet α := ofBag added ++ neg (ofBag retired)

/-- The weight of a query over sources split into a part `k` and a part `x`. -/
private theorem weight_evalZ_split (q : Query α) (env k x : Nat → List α)
    (h : ∀ s, (env s).Perm (k s ++ x s)) (b : α) :
    weight b (evalZ (fun s => ofBag (env s)) q) =
      weight b (evalZ (fun s => ofBag (k s)) q) + weight b (evalZ (fun s => ofBag (x s)) q) := by
  have h₁ : (evalZ (fun s => ofBag (env s)) q).Perm
      (evalZ (fun s => ofBag (k s) ++ ofBag (x s)) q) :=
    evalZ_perm _ _ (fun s => by simpa [ofBag, List.map_append] using (h s).map _) q
  rw [weight_perm b (h₁.trans (evalZ_add _ _ q)), weight_append]

private theorem weight_split (q : Query α) (env k x : Nat → List α)
    (h : ∀ s, (env s).Perm (k s ++ x s)) (b : α) :
    ((eval env q).count b : Int) =
      weight b (evalZ (fun s => ofBag (k s)) q) + weight b (evalZ (fun s => ofBag (x s)) q) := by
  rw [← weight_ofBag, ← evalZ_ofBag, weight_evalZ_split q env k x h]

/-- The weight of a query over the changes of the sources. -/
private theorem weight_change (q : Query α) (x y : Nat → List α) (b : α) :
    weight b (evalZ (fun s => change (x s) (y s)) q) =
      weight b (evalZ (fun s => ofBag (x s)) q) - weight b (evalZ (fun s => ofBag (y s)) q) := by
  have hz := weight_perm b (evalZ_add (fun s => ofBag (x s)) (fun s => neg (ofBag (y s))) q)
  simp only [change] at hz ⊢
  rw [hz, weight_append, evalZ_neg, weight_neg]
  omega

/--
A linear model's change is its query over the sources' changes: with each source's old rows the
kept and the retired rows, and its new rows the kept and the added rows, the query's new result
counts each row as the old result plus the weight of the query over the changes.
-/
theorem delta_correct (q : Query α) (old new kept added retired : Nat → List α)
    (hold : ∀ s, (old s).Perm (kept s ++ retired s))
    (hnew : ∀ s, (new s).Perm (kept s ++ added s)) (b : α) :
    ((eval new q).count b : Int) =
      (eval old q).count b + weight b (evalZ (fun s => change (added s) (retired s)) q) := by
  rw [weight_split q new kept added hnew, weight_split q old kept retired hold, weight_change]
  omega

/--
Cancelling the rows two sides share: with inserted rows `xs` the bag `ps` plus the common rows
`cs`, and deleted rows `ys` the bag `ns` plus `cs`, evaluating the query over `ps` and `ns` gives
the same weights as over `xs` and `ys`.
-/
theorem cancel_correct (q : Query α) (xs ys ps ns cs : Nat → List α)
    (hx : ∀ s, (xs s).Perm (ps s ++ cs s)) (hy : ∀ s, (ys s).Perm (ns s ++ cs s)) (b : α) :
    weight b (evalZ (fun s => change (xs s) (ys s)) q) =
      weight b (evalZ (fun s => change (ps s) (ns s)) q) := by
  rw [weight_change, weight_change, weight_evalZ_split q xs ps cs hx,
    weight_evalZ_split q ys ns cs hy]
  omega

end Delta

section Files

variable {α : Type}

/-- A data file: its id and its rows. A file never changes once written. -/
structure File (α : Type) where
  id : Nat
  rows : List α

/-- The rows of a version's live files. -/
def rowsOf (fs : List (File α)) : List α := fs.flatMap File.rows

/-- The ids of files. -/
def ids (fs : List (File α)) : List Nat := fs.map File.id

/-- The files of `before` that `after` still has. -/
def kept (before after : List (File α)) : List (File α) :=
  before.filter fun f => decide (f.id ∈ ids after)

/-- The files of `before` that `after` retired: their rows are deleted (−1). -/
def retired (before after : List (File α)) : List (File α) :=
  before.filter fun f => !decide (f.id ∈ ids after)

/-- The files `after` added since `before`: their rows are inserted (+1). -/
def added (before after : List (File α)) : List (File α) :=
  after.filter fun f => !decide (f.id ∈ ids before)

private theorem rowsOf_split (fs : List (File α)) (p : File α → Bool) :
    (rowsOf fs).Perm
      (rowsOf (fs.filter p) ++ rowsOf (fs.filter fun f => !p f)) := by
  have h := (List.filter_append_perm p fs).symm.flatMap_right File.rows
  simpa [rowsOf, List.flatMap_append] using h

private theorem nodup_of_ids {fs : List (File α)} (h : (ids fs).Nodup) : fs.Nodup := by
  rw [List.nodup_iff_pairwise_ne] at h ⊢
  exact List.Pairwise.of_map File.id (fun f g hne heq => hne (heq ▸ rfl)) h

/--
The file diff of two versions of a table: the older version's rows are the kept files' and the
retired files' rows, and the newer version's are the kept files' and the added files' rows. Files
are told apart by id (unique in each version), and a file with the same id in both is the same
file.
-/
theorem diff_split (before after : List (File α)) (hb : (ids before).Nodup)
    (ha : (ids after).Nodup)
    (same : ∀ f ∈ before, ∀ g ∈ after, f.id = g.id → f = g) :
    (rowsOf before).Perm (rowsOf (kept before after) ++ rowsOf (retired before after)) ∧
      (rowsOf after).Perm (rowsOf (kept before after) ++ rowsOf (added before after)) := by
  refine ⟨rowsOf_split before _, ?_⟩
  refine (rowsOf_split after fun f => decide (f.id ∈ ids before)).trans (List.Perm.append_right _ ?_)
  apply List.Perm.flatMap_right
  have hnb := nodup_of_ids hb
  have hna := nodup_of_ids ha
  unfold kept
  rw [List.perm_ext_iff_of_nodup (hna.sublist List.filter_sublist)
    (hnb.sublist List.filter_sublist)]
  intro g
  simp only [List.mem_filter, decide_eq_true_eq, ids, List.mem_map]
  constructor
  · rintro ⟨hg, f, hf, hid⟩
    exact ⟨same f hf g hg hid ▸ hf, g, hg, rfl⟩
  · rintro ⟨hg, f, hf, hid⟩
    exact ⟨(same g hg f hf hid.symm).symm ▸ hf, g, hg, rfl⟩

end Files

section Apply

variable {α : Type} [DecidableEq α]

/-- Removes `n` copies of `a`. -/
def eraseN (a : α) : Nat → List α → List α
  | 0, l => l
  | n + 1, l => eraseN a n (l.erase a)

theorem count_eraseN_self (a : α) (n : Nat) (l : List α) (h : n ≤ l.count a) :
    (eraseN a n l).count a = l.count a - n := by
  induction n generalizing l with
  | zero => rfl
  | succ n ih =>
    simp only [eraseN]
    rw [ih (l.erase a) (by rw [List.count_erase_self]; omega), List.count_erase_self]
    omega

theorem count_eraseN_ne (a b : α) (n : Nat) (l : List α) (h : b ≠ a) :
    (eraseN a n l).count b = l.count b := by
  induction n generalizing l with
  | zero => rfl
  | succ n ih => simp only [eraseN]; rw [ih, List.count_erase_of_ne h]

/--
Applies net weights to a table's rows in order: a positive weight inserts that many copies, a
negative one deletes that many, and a delete of more copies than the table holds fails.
-/
def applyNet : List α → ZSet α → Option (List α)
  | t, [] => some t
  | t, (a, w) :: z =>
    if 0 ≤ w then applyNet (t ++ List.replicate w.toNat a) z
    else if (-w).toNat ≤ t.count a then applyNet (eraseN a (-w).toNat t) z
    else none

theorem applyNet_count (t t' : List α) (z : ZSet α) (h : applyNet t z = some t') (b : α) :
    (t'.count b : Int) = t.count b + weight b z := by
  induction z generalizing t with
  | nil => simp [applyNet] at h; subst h; simp [weight]
  | cons e z ih =>
    obtain ⟨a, w⟩ := e
    simp only [applyNet] at h
    split at h
    · rw [ih _ h]
      simp only [List.count_append, List.count_replicate, weight, beq_iff_eq]
      by_cases hab : a = b <;> simp [hab] <;> omega
    · split at h
      · rw [ih _ h]
        simp only [weight]
        by_cases hab : a = b
        · subst hab; rw [count_eraseN_self _ _ _ (by assumption)]; simp; omega
        · rw [count_eraseN_ne a b _ _ (Ne.symm hab)]; simp [hab]
      · simp at h

/-- The distinct rows of a list, in first-seen order. -/
def dedup : List α → List α
  | [] => []
  | a :: l => a :: (dedup l).filter (· ≠ a)

theorem mem_dedup (b : α) (l : List α) : b ∈ dedup l ↔ b ∈ l := by
  induction l with
  | nil => simp [dedup]
  | cons a l ih =>
    simp only [dedup, List.mem_cons, List.mem_filter, ih, decide_eq_true_eq]
    by_cases h : b = a <;> simp [h]

theorem nodup_dedup (l : List α) : (dedup l).Nodup := by
  induction l with
  | nil => simp [dedup]
  | cons a l ih =>
    simp only [dedup, List.nodup_cons, List.mem_filter, decide_eq_true_eq]
    exact ⟨by simp, ih.sublist List.filter_sublist⟩

/--
The net weight of each row of a Z-set with a nonzero one, once per row: the change a build applies
after cancelling the inserted and deleted copies of the same row.
-/
def consolidate (z : ZSet α) : ZSet α :=
  ((dedup (z.map Prod.fst)).filter fun a => weight a z ≠ 0).map fun a => (a, weight a z)

private theorem weight_map_nodup (g : α → Int) (b : α) (L : List α) (h : L.Nodup) :
    weight b (L.map fun a => (a, g a)) = if b ∈ L then g b else 0 := by
  induction L with
  | nil => simp [weight]
  | cons a L ih =>
    rw [List.nodup_cons] at h
    simp only [List.map_cons, weight, ih h.2, List.mem_cons]
    by_cases hab : a = b
    · subst hab; simp [h.1]
    · have : b ≠ a := Ne.symm hab
      simp [hab, this]

private theorem weight_of_not_mem (b : α) (z : ZSet α) (h : b ∉ z.map Prod.fst) :
    weight b z = 0 := by
  induction z with
  | nil => rfl
  | cons e z ih =>
    obtain ⟨a, w⟩ := e
    simp only [List.map_cons, List.mem_cons, not_or] at h
    simp [weight, Ne.symm h.1, ih h.2]

theorem weight_consolidate (b : α) (z : ZSet α) : weight b (consolidate z) = weight b z := by
  unfold consolidate
  rw [weight_map_nodup _ _ _ ((nodup_dedup _).sublist List.filter_sublist)]
  simp only [List.mem_filter, mem_dedup, decide_eq_true_eq]
  by_cases hm : b ∈ z.map Prod.fst
  · by_cases hw : weight b z = 0 <;> simp [hm, hw]
  · simp [hm, weight_of_not_mem b z hm]

/-- Applies a change to a table's rows by whole-row match, or fails. -/
def apply (t : List α) (z : ZSet α) : Option (List α) := applyNet t (consolidate z)

/-- A successful apply adds each row's weight to its count. -/
theorem apply_count (t t' : List α) (z : ZSet α) (h : apply t z = some t') (b : α) :
    (t'.count b : Int) = t.count b + weight b z := by
  rw [applyNet_count t t' _ h b, weight_consolidate]

private theorem applyNet_isSome (L : ZSet α) (t : List α) (hk : (L.map Prod.fst).Nodup)
    (hw : ∀ e ∈ L, 0 ≤ (t.count e.1 : Int) + e.2) : (applyNet t L).isSome := by
  induction L generalizing t with
  | nil => simp [applyNet]
  | cons e L ih =>
    obtain ⟨a, w⟩ := e
    simp only [List.map_cons, List.nodup_cons, List.mem_map] at hk
    have hne : ∀ e ∈ L, e.1 ≠ a := fun e he heq => hk.1 ⟨e, he, heq⟩
    have ha : 0 ≤ (t.count a : Int) + w := hw (a, w) (by simp)
    simp only [applyNet]
    split
    · apply ih _ hk.2
      intro e he
      have := hw e (List.mem_cons_of_mem _ he)
      simp only [List.count_append, List.count_replicate, beq_iff_eq]
      simp [Ne.symm (hne e he)]; omega
    · have hle : (-w).toNat ≤ t.count a := by omega
      simp only [hle, ↓reduceIte]
      apply ih _ hk.2
      intro e he
      rw [count_eraseN_ne a e.1 _ _ (hne e he)]
      exact hw e (List.mem_cons_of_mem _ he)

/-- An apply fails only when some row's count would go below zero. -/
theorem apply_some (t : List α) (z : ZSet α) (h : ∀ b, 0 ≤ (t.count b : Int) + weight b z) :
    (apply t z).isSome := by
  unfold apply consolidate
  apply applyNet_isSome
  · simpa [List.map_map, Function.comp_def] using (nodup_dedup _).sublist List.filter_sublist
  · intro e he
    simp only [List.mem_map] at he
    obtain ⟨a, _, rfl⟩ := he
    exact h a

end Apply

section Changes

variable {α : Type} [DecidableEq α]

/--
The change of one transaction: the rows of the files it added with +1, and of the files it
retired with −1, taken against the files live before it (`before`, which includes the earlier
transactions of its batch) and after it.
-/
def txChange (before after : List (File α)) : ZSet α :=
  change (rowsOf (added before after)) (rowsOf (retired before after))

/-- Two file sets a diff can compare: ids unique in each, and a shared id is the same file. -/
def Comparable (before after : List (File α)) : Prop :=
  (ids before).Nodup ∧ (ids after).Nodup ∧ ∀ f ∈ before, ∀ g ∈ after, f.id = g.id → f = g

private theorem weight_change_count (xs ys : List α) (b : α) :
    weight b (change xs ys) = (xs.count b : Int) - ys.count b := by
  simp only [change, weight_append, weight_neg, weight_ofBag]; omega

/-- One transaction's change carries the rows before it to the rows after it. -/
theorem txChange_correct (before after : List (File α)) (h : Comparable before after) (b : α) :
    ((rowsOf after).count b : Int) = (rowsOf before).count b + weight b (txChange before after) := by
  obtain ⟨hb, hk⟩ := diff_split before after h.1 h.2.1 h.2.2
  rw [txChange, weight_change_count, hb.count_eq, hk.count_eq, List.count_append,
    List.count_append]
  omega

/--
The changes of a sequence of transactions, in commit order: the states are the live files before
the first transaction and after each one, so each change is taken against the state the earlier
transactions left, those of its own batch included.
-/
def changesOf : List (List (File α)) → List (ZSet α)
  | s :: t :: rest => txChange s t :: changesOf (t :: rest)
  | _ => []

/-- Every two consecutive states of a sequence are comparable. -/
def Steps : List (List (File α)) → Prop
  | s :: t :: rest => Comparable s t ∧ Steps (t :: rest)
  | _ => True

/-- The rows of the last state of a sequence (`[]` for an empty one). -/
def lastRows (states : List (List (File α))) : List α := rowsOf (states.getLastD [])

/--
Per-transaction changes compose: the sum of the changes of the transactions after version `a`,
applied to the rows at `a`, gives the rows at `b`. This extends `diff_split` from one diff to a
sequence, as group commit applies several transactions per version.
-/
theorem changes_compose (s : List (File α)) (rest : List (List (File α)))
    (h : Steps (s :: rest)) (b : α) :
    ((lastRows (s :: rest)).count b : Int) =
      (rowsOf s).count b + weight b (changesOf (s :: rest)).flatten := by
  induction rest generalizing s with
  | nil => simp [lastRows, changesOf, weight]
  | cons t rest ih =>
    simp only [Steps] at h
    have hl : lastRows (s :: t :: rest) = lastRows (t :: rest) := by
      simp [lastRows]
    rw [hl, ih t h.2, changesOf, List.flatten_cons, weight_append, txChange_correct s t h.1 b]
    omega

/--
The net form: the changes of every transaction from `a` to `b`, summed, have the weights of the
one file diff of the two versions.
-/
theorem changes_net (s : List (File α)) (rest : List (List (File α)))
    (h : Steps (s :: rest)) (hn : Comparable s ((s :: rest).getLastD []))
    (b : α) :
    weight b (changesOf (s :: rest)).flatten = weight b (txChange s ((s :: rest).getLastD [])) := by
  have h₁ := changes_compose s rest h b
  have h₂ := txChange_correct s _ hn b
  simp only [lastRows] at h₁
  omega

/--
A compaction's change is empty: when the files a transaction added hold exactly the rows of the
files it retired, every row's weight is 0, so the feed skips reading them.
-/
theorem rewrite_change_zero (before after : List (File α))
    (h : (rowsOf (added before after)).Perm (rowsOf (retired before after))) (b : α) :
    weight b (txChange before after) = 0 := by
  rw [txChange, weight_change_count, h.count_eq]; omega

/-- Consolidating each transaction's change on its own keeps the sum of the changes. -/
theorem consolidate_each (zs : List (ZSet α)) (b : α) :
    weight b (zs.map consolidate).flatten = weight b zs.flatten := by
  induction zs with
  | nil => rfl
  | cons z zs ih =>
    simp only [List.map_cons, List.flatten_cons, weight_append, weight_consolidate, ih]

end Changes

section Schemas

variable {ρ α : Type} [DecidableEq α]

/--
A stored file: its id, the schema version it was written at, and its rows in that version's
columns. A file never changes once written, so files with the same id are equal.
-/
structure Stored (ρ : Type) where
  id : Nat
  version : Nat
  rows : List ρ

/--
A stored file read in the columns of the target schema: `read v` maps a row written at version
`v` by column id (a column the version lacks reads as NULL, one the target dropped is left out).
-/
def readFile (read : Nat → ρ → α) (f : Stored ρ) : File α := ⟨f.id, f.rows.map (read f.version)⟩

/-- A version's live files read in the target schema. -/
def readFiles (read : Nat → ρ → α) (fs : List (Stored ρ)) : List (File α) := fs.map (readFile read)

/-- Two sets of stored files a diff can compare: ids unique in each, a shared id the same file. -/
def SComparable (before after : List (Stored ρ)) : Prop :=
  (before.map Stored.id).Nodup ∧ (after.map Stored.id).Nodup ∧
    ∀ f ∈ before, ∀ g ∈ after, f.id = g.id → f = g

/-- Every two consecutive states of a sequence of stored files are comparable. -/
def SSteps : List (List (Stored ρ)) → Prop
  | s :: t :: rest => SComparable s t ∧ SSteps (t :: rest)
  | _ => True

omit [DecidableEq α] in
theorem ids_readFiles (read : Nat → ρ → α) (fs : List (Stored ρ)) :
    ids (readFiles read fs) = fs.map Stored.id := by
  simp [ids, readFiles, readFile]

omit [DecidableEq α] in
/-- Reading by column id keeps two versions comparable: it changes rows, never ids. -/
theorem comparable_read (read : Nat → ρ → α) (before after : List (Stored ρ))
    (h : SComparable before after) : Comparable (readFiles read before) (readFiles read after) := by
  refine ⟨by rw [ids_readFiles]; exact h.1, by rw [ids_readFiles]; exact h.2.1, ?_⟩
  intro f hf g hg hid
  simp only [readFiles, List.mem_map] at hf hg
  obtain ⟨f', hf', rfl⟩ := hf
  obtain ⟨g', hg', rfl⟩ := hg
  rw [h.2.2 f' hf' g' hg' hid]

omit [DecidableEq α] in
theorem steps_read (read : Nat → ρ → α) :
    ∀ states : List (List (Stored ρ)), SSteps states → Steps (states.map (readFiles read))
  | [] , _ => trivial
  | [_], _ => trivial
  | s :: t :: rest, h => ⟨comparable_read read s t h.1, steps_read read (t :: rest) h.2⟩

/--
Changes across schema changes compose: with every file read in the target schema by column id,
the per-transaction changes after version `a`, applied to the rows at `a` read in that schema,
give the rows at `b`.
-/
theorem changes_compose_read (read : Nat → ρ → α) (s : List (Stored ρ))
    (rest : List (List (Stored ρ))) (h : SSteps (s :: rest)) (b : α) :
    ((lastRows ((s :: rest).map (readFiles read))).count b : Int) =
      (rowsOf (readFiles read s)).count b +
        weight b (changesOf ((s :: rest).map (readFiles read))).flatten :=
  changes_compose (readFiles read s) (rest.map (readFiles read)) (steps_read read (s :: rest) h) b

/-- The net form across schema changes: the read changes sum to the read diff of the two ends. -/
theorem changes_net_read (read : Nat → ρ → α) (s : List (Stored ρ))
    (rest : List (List (Stored ρ))) (h : SSteps (s :: rest))
    (hn : SComparable s ((s :: rest).getLastD [])) (b : α) :
    weight b (changesOf ((s :: rest).map (readFiles read))).flatten =
      weight b (txChange (readFiles read s) (readFiles read ((s :: rest).getLastD []))) := by
  have hl : ((s :: rest).map (readFiles read)).getLastD [] =
      readFiles read ((s :: rest).getLastD []) := by
    rw [List.getLastD_eq_getLast?, List.getLastD_eq_getLast?, List.getLast?_map]
    cases (s :: rest).getLast? <;> rfl
  have := changes_net (readFiles read s) (rest.map (readFiles read))
    (steps_read read (s :: rest) h) (by rw [← List.map_cons, hl]; exact comparable_read read _ _ hn) b
  rw [← List.map_cons, hl] at this
  exact this

omit [DecidableEq α] in
/-- A transaction that keeps every file has no change. -/
theorem txChange_self (fs : List (File α)) : txChange fs fs = [] := by
  have hin : ∀ f ∈ fs, f.id ∈ ids fs := fun f hf => List.mem_map_of_mem hf
  have ha : added fs fs = [] := List.filter_eq_nil_iff.mpr fun f hf => by simp [hin f hf]
  have hr : retired fs fs = [] := List.filter_eq_nil_iff.mpr fun f hf => by simp [hin f hf]
  simp [txChange, ha, hr, change, rowsOf, ofBag, neg]

omit [DecidableEq α] in
/--
A transaction that changes only the schema (`alter table` without a rewrite) has no rows: its
files stay, and every file is read in the target schema either way.
-/
theorem schema_only_zero (read : Nat → ρ → α) (fs : List (Stored ρ)) :
    txChange (readFiles read fs) (readFiles read fs) = [] := txChange_self _

/--
A rewrite across a schema change (`alter table` that rewrites its files) has no change when its
output, read in the target schema, holds the rows its retired files read as.
-/
theorem rewrite_read_zero (read : Nat → ρ → α) (before after : List (Stored ρ))
    (h : (rowsOf (added (readFiles read before) (readFiles read after))).Perm
      (rowsOf (retired (readFiles read before) (readFiles read after)))) (b : α) :
    weight b (txChange (readFiles read before) (readFiles read after)) = 0 :=
  rewrite_change_zero _ _ h b

/--
A restore retires every live file and adds the restored version's files under new ids: its change
is the restored rows minus the rows before it, both read in the target schema.
-/
theorem restore_change (read : Nat → ρ → α) (before restored : List (Stored ρ))
    (h : SComparable before restored) (b : α) :
    weight b (txChange (readFiles read before) (readFiles read restored)) =
      ((rowsOf (readFiles read restored)).count b : Int) - (rowsOf (readFiles read before)).count b := by
  have := txChange_correct _ _ (comparable_read read before restored h) b
  omega

end Schemas

section Pairing

variable {α κ : Type} [DecidableEq α] [DecidableEq κ]

/-- The kind of a changed row, as `changes` labels it. -/
inductive ChangeKind where
  | insert
  | delete
  | updateBefore
  | updateAfter
  deriving DecidableEq

/-- The weight a labeled row carries: inserts and update images after +1, the rest −1. -/
def ChangeKind.sign : ChangeKind → Int
  | .insert | .updateAfter => 1
  | .delete | .updateBefore => -1

/-- The Z-set of labeled rows. -/
def labeledZ (rows : List (α × ChangeKind)) : ZSet α := rows.map fun r => (r.1, r.2.sign)

/-- The rows of a list whose key is `c`. -/
def withKey (key : α → κ) (c : κ) (xs : List α) : Nat := xs.countP fun a => key a = c

/--
Pairs one transaction's deleted rows `dels` and inserted rows `ins` (after consolidation) by key:
a key with exactly one deleted and one inserted row is an update, as `update_before` and
`update_after`; every other row stays a delete or an insert, so a key that isn't unique pairs
nothing.
-/
def pairByKey (key : α → κ) (dels ins : List α) : List (α × ChangeKind) :=
  let paired (a : α) := withKey key (key a) dels = 1 ∧ withKey key (key a) ins = 1
  dels.map (fun a => (a, if paired a then .updateBefore else .delete)) ++
    ins.map (fun a => (a, if paired a then .updateAfter else .insert))

/-- Pairing keeps the Z-set: each row keeps its weight, only its label changes. -/
theorem pairByKey_weight (key : α → κ) (dels ins : List α) (b : α) :
    weight b (labeledZ (pairByKey key dels ins)) = weight b (change ins dels) := by
  have hd : labeledZ (dels.map (fun a => (a, if withKey key (key a) dels = 1 ∧
      withKey key (key a) ins = 1 then ChangeKind.updateBefore else .delete))) =
      neg (ofBag dels) := by
    simp only [labeledZ, neg, ofBag, List.map_map]
    congr 1; funext a; simp only [Function.comp_apply]; split <;> rfl
  have hi : labeledZ (ins.map (fun a => (a, if withKey key (key a) dels = 1 ∧
      withKey key (key a) ins = 1 then ChangeKind.updateAfter else .insert))) = ofBag ins := by
    simp only [labeledZ, ofBag, List.map_map]
    congr 1; funext a; simp only [Function.comp_apply]; split <;> rfl
  simp only [pairByKey, labeledZ, List.map_append] at hd hi ⊢
  rw [weight_append, hd, hi, change, weight_append]; omega

/-- The rows of a key `c` labeled `k`. -/
def labeled (key : α → κ) (c : κ) (k : ChangeKind) (rows : List (α × ChangeKind)) : Nat :=
  rows.countP fun r => key r.1 = c ∧ r.2 = k

omit [DecidableEq α] in
private theorem countP_label (key : α → κ) (c : κ) (xs : List α) (lab : α → ChangeKind)
    (L k : ChangeKind) (hl : ∀ a, key a = c → lab a = L) :
    (xs.map fun a => (a, lab a)).countP (fun r => key r.1 = c ∧ r.2 = k) =
      if L = k then withKey key c xs else 0 := by
  induction xs with
  | nil => simp [withKey]
  | cons a xs ih =>
    simp only [List.map_cons, List.countP_cons, ih, withKey]
    by_cases hc : key a = c
    · rw [hl a hc]; by_cases hk : L = k <;> simp [hc, hk]
    · simp [hc]

omit [DecidableEq α] in
/--
Updates pair one to one: for every key, the transaction has as many `update_before` rows as
`update_after` rows, and at most one of each.
-/
theorem pairByKey_one_to_one (key : α → κ) (dels ins : List α) (c : κ) :
    labeled key c .updateBefore (pairByKey key dels ins) =
        labeled key c .updateAfter (pairByKey key dels ins) ∧
      labeled key c .updateBefore (pairByKey key dels ins) ≤ 1 := by
  let p := withKey key c dels = 1 ∧ withKey key c ins = 1
  have hq : ∀ a, key a = c → ((withKey key (key a) dels = 1 ∧ withKey key (key a) ins = 1) ↔ p) :=
    fun a h => by rw [h]
  simp only [labeled, pairByKey, List.countP_append]
  by_cases hp : p
  · have hb : ∀ a, key a = c → (if withKey key (key a) dels = 1 ∧ withKey key (key a) ins = 1
        then ChangeKind.updateBefore else .delete) = .updateBefore :=
      fun a h => by have h' := (hq a h).mpr hp; simp only [h', and_self, ite_true]
    have ha : ∀ a, key a = c → (if withKey key (key a) dels = 1 ∧ withKey key (key a) ins = 1
        then ChangeKind.updateAfter else .insert) = .updateAfter :=
      fun a h => by have h' := (hq a h).mpr hp; simp only [h', and_self, ite_true]
    rw [countP_label key c dels _ _ _ hb, countP_label key c ins _ _ _ ha,
      countP_label key c dels _ _ _ hb, countP_label key c ins _ _ _ ha]
    obtain ⟨h1, h2⟩ := hp
    simp [h1, h2]
  · have hb : ∀ a, key a = c → (if withKey key (key a) dels = 1 ∧ withKey key (key a) ins = 1
        then ChangeKind.updateBefore else .delete) = .delete :=
      fun a h => by
        have h' : ¬(withKey key (key a) dels = 1 ∧ withKey key (key a) ins = 1) :=
          fun h' => hp ((hq a h).mp h')
        simp only [h', ite_false]
    have ha : ∀ a, key a = c → (if withKey key (key a) dels = 1 ∧ withKey key (key a) ins = 1
        then ChangeKind.updateAfter else .insert) = .insert :=
      fun a h => by
        have h' : ¬(withKey key (key a) dels = 1 ∧ withKey key (key a) ins = 1) :=
          fun h' => hp ((hq a h).mp h')
        simp only [h', ite_false]
    rw [countP_label key c dels _ _ _ hb, countP_label key c ins _ _ _ ha,
      countP_label key c dels _ _ _ hb, countP_label key c ins _ _ _ ha]
    simp

end Pairing

section Refresh

open Query

variable {α : Type} [DecidableEq α]

/--
An incremental refresh equals a full rebuild: a table holding the query's result over the old
sources, with the change of the query over the sources' changes applied, holds the query's result
over the new sources; and the apply never fails.
-/
theorem refresh_correct (q : Query α) (old new kept added retired : Nat → List α)
    (hold : ∀ s, (old s).Perm (kept s ++ retired s))
    (hnew : ∀ s, (new s).Perm (kept s ++ added s)) (t : List α)
    (ht : ∀ b, t.count b = (eval old q).count b) :
    ∃ t', apply t (evalZ (fun s => change (added s) (retired s)) q) = some t' ∧
      ∀ b, t'.count b = (eval new q).count b := by
  have hd := delta_correct q old new kept added retired hold hnew
  have hs := apply_some t (evalZ (fun s => change (added s) (retired s)) q) (fun b => by
    rw [ht b, ← hd b]; omega)
  obtain ⟨t', ht'⟩ := Option.isSome_iff_exists.mp hs
  refine ⟨t', ht', fun b => ?_⟩
  have := apply_count _ _ _ ht' b
  rw [ht b, ← hd b] at this
  omega

end Refresh

end Wvlet.Incremental
