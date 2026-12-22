/-
Licensed under the Apache License, Version 2.0.

The delta rules of aggregations, `distinct`, and partitioned window functions (DBSP, VLDB '23;
Enzyme), as `wvlet build` refreshes `materialized: 'incremental'` models that group their rows.

An aggregation is not linear, but it is local to its keys (`KeyLocal`): the output rows of a key
depend only on the input rows of that key. Grouping (`groupAgg`, one row `(k, f group)` per key)
and `distinct` (`dedup`, a row is its own key) are key-local (`groupAgg_local`, `dedup_local`), and
so is a filter of their output (`filter_local`), such as `having`. Window functions partitioned by a
key are key-local too (`partitioned_local`): a row's values depend only on the rows of its
partition, and the row keeps its key. Windows with different partitions share the key of the
columns they have in common, as every partition lies in one group of those. Their input is a query
with a delta rule (`ZSet.lean`, `Join.lean`), whose change `dz` the build computes as before.

- Recompute (`recompute_correct`): the keys of the input rows whose weight changed (`ck`) are the
  only keys whose output rows can change. The build evaluates the operator over the new input for
  those keys, reads the model's rows of those keys from its table, and applies the difference by
  whole-row match. The refreshed table equals a full rebuild, and the apply never fails. This holds
  for any aggregate `f` that depends only on the rows of its group (`CountInvariant`), so every
  aggregate is supported, not only those with a merge.
- Merge (`mergeRows_correct`): when the change only inserts rows (`adds`), an aggregate with a
  merge `m` (`f (xs ++ ys) = m (f xs) (f ys)` and `m (f []) y = y`) needs no reread of the
  sources: the stored row of each changed key is merged with the aggregate of its inserted rows.
  Count (`count_merges`), SQL's sum (`sum_merges`, NULL when no value is non-NULL) and max
  (`max_merges`) merge; min is max of the reversed order. Merged rows are the recomputed rows, so
  `recompute_correct` applies to them.
-/
import WvletFormal.Incremental.ZSet

namespace Wvlet.Incremental

section Counts

variable {α : Type} [DecidableEq α]

theorem count_filter_ite (p : α → Bool) (b : α) (l : List α) :
    (l.filter p).count b = if p b then l.count b else 0 := by
  induction l with
  | nil => simp
  | cons a l ih =>
    by_cases hp : p a
    · rw [List.filter_cons_of_pos hp]
      by_cases hab : a = b
      · subst hab; simp [hp, ih]
      · rw [List.count_cons_of_ne hab, List.count_cons_of_ne hab, ih]
    · rw [List.filter_cons_of_neg hp]
      by_cases hab : a = b
      · subst hab; simp [hp, ih]
      · rw [List.count_cons_of_ne hab, ih]

theorem count_map_nodup {κ γ : Type} [DecidableEq κ] [DecidableEq γ] (g : κ → γ) (L : List κ)
    (h : L.Nodup) (b : κ × γ) :
    (L.map fun k => (k, g k)).count b = if b.1 ∈ L ∧ b.2 = g b.1 then 1 else 0 := by
  induction L with
  | nil => simp
  | cons k L ih =>
    rw [List.nodup_cons] at h
    simp only [List.map_cons, List.count_cons, ih h.2, List.mem_cons, beq_iff_eq]
    obtain ⟨b1, b2⟩ := b
    by_cases hk : b1 = k
    · subst hk
      by_cases hg : b2 = g b1
      · simp [hg, h.1]
      · simp [hg, h.1]; exact fun he => hg he.symm
    · have : (k, g k) ≠ (b1, b2) := fun he => hk (congrArg Prod.fst he).symm
      simp [hk, this]

/-- Two bags with the same count of every row. -/
def SameCounts (xs ys : List α) : Prop := ∀ a, xs.count a = ys.count a

theorem mem_of_sameCounts {xs ys : List α} (h : SameCounts xs ys) (a : α) : a ∈ xs ↔ a ∈ ys := by
  rw [← List.count_pos_iff, ← List.count_pos_iff, h a]

end Counts

section Recompute

variable {α β κ : Type} [DecidableEq α] [DecidableEq β] [DecidableEq κ]

/-- The output rows of each key depend only on the input rows of that key. -/
def KeyLocal (op : List α → List β) (inKey : α → κ) (outKey : β → κ) : Prop :=
  ∀ xs b, (op xs).count b = (op (xs.filter fun a => inKey a = outKey b)).count b

/-- The operator depends only on how many copies of each row its input holds. -/
def CountInvariant (op : List α → List β) : Prop :=
  ∀ xs ys, SameCounts xs ys → SameCounts (op xs) (op ys)

/-- The rows of a table whose key is in `ck`. -/
def ofKeys (outKey : β → κ) (ck : List κ) (t : List β) : List β :=
  t.filter fun b => decide (outKey b ∈ ck)

theorem weight_change_bags (b : β) (xs ys : List β) :
    weight b (change xs ys) = (xs.count b : Int) - ys.count b := by
  simp only [change, weight_append, weight_neg, weight_ofBag]; omega

/--
Recomputing the changed keys equals a full rebuild: with the new input's counts the old input's
plus the input change `dz`, every key of a row whose weight changed in `ck`, and the table holding
the operator's old output, applying the new output rows of the keys in `ck` minus the table's rows
of those keys gives the operator's new output, and the apply never fails.
-/
theorem recompute_correct (op : List α → List β) (inKey : α → κ) (outKey : β → κ)
    (hl : KeyLocal op inKey outKey) (hi : CountInvariant op) (old new : List α) (dz : ZSet α)
    (hd : ∀ a, (new.count a : Int) = old.count a + weight a dz) (ck : List κ)
    (hck : ∀ a, weight a dz ≠ 0 → inKey a ∈ ck) (t : List β)
    (ht : ∀ b, t.count b = (op old).count b) :
    ∃ t', apply t (change (ofKeys outKey ck (op new)) (ofKeys outKey ck t)) = some t' ∧
      ∀ b, t'.count b = (op new).count b := by
  have hw : ∀ b, (t.count b : Int) +
      weight b (change (ofKeys outKey ck (op new)) (ofKeys outKey ck t)) = (op new).count b := by
    intro b
    rw [weight_change_bags]
    simp only [ofKeys, count_filter_ite, decide_eq_true_eq]
    by_cases hk : outKey b ∈ ck
    · simp only [hk, ↓reduceIte]; omega
    · simp only [hk, ↓reduceIte]
      suffices h : t.count b = (op new).count b by omega
      rw [ht b, hl old b, hl new b]
      have hs : SameCounts (old.filter fun a => inKey a = outKey b)
          (new.filter fun a => inKey a = outKey b) := by
        intro a
        simp only [count_filter_ite, decide_eq_true_eq]
        by_cases ha : inKey a = outKey b
        · have : weight a dz = 0 :=
            Classical.byContradiction fun hne => hk (ha ▸ hck a hne)
          have := hd a
          simp only [ha, ↓reduceIte]; omega
        · simp [ha]
      rw [hi _ _ hs b]
  have hs := apply_some t (change (ofKeys outKey ck (op new)) (ofKeys outKey ck t))
    (fun b => by rw [hw b]; omega)
  obtain ⟨t', ht'⟩ := Option.isSome_iff_exists.mp hs
  refine ⟨t', ht', fun b => ?_⟩
  have := apply_count _ _ _ ht' b
  rw [hw b] at this
  omega

omit [DecidableEq α] in
/-- A filter of a key-local operator's output, such as `having`, is key-local. -/
theorem filter_local (op : List α → List β) (inKey : α → κ) (outKey : β → κ) (p : β → Bool)
    (hl : KeyLocal op inKey outKey) : KeyLocal (fun xs => (op xs).filter p) inKey outKey := by
  intro xs b
  simp only [count_filter_ite]
  rw [hl xs b]

theorem filter_invariant (op : List α → List β) (p : β → Bool) (hi : CountInvariant op) :
    CountInvariant (fun xs => (op xs).filter p) := by
  intro xs ys h b
  simp only [count_filter_ite]
  rw [hi xs ys h b]

end Recompute

section Group

variable {α κ γ : Type} [DecidableEq α] [DecidableEq κ] [DecidableEq γ]

/-- The rows of key `k`. -/
def group (key : α → κ) (xs : List α) (k : κ) : List α := xs.filter fun a => key a = k

/-- Group by `key` and aggregate each group with `f`: one row `(k, f (group k))` per key. -/
def groupAgg (key : α → κ) (f : List α → γ) (xs : List α) : List (κ × γ) :=
  (dedup (xs.map key)).map fun k => (k, f (group key xs k))

omit [DecidableEq α] in
theorem count_groupAgg (key : α → κ) (f : List α → γ) (xs : List α) (b : κ × γ) :
    (groupAgg key f xs).count b =
      if b.1 ∈ xs.map key ∧ b.2 = f (group key xs b.1) then 1 else 0 := by
  unfold groupAgg
  rw [count_map_nodup _ _ (nodup_dedup _)]
  simp only [mem_dedup]

omit [DecidableEq α] in
theorem group_filter (key : α → κ) (xs : List α) (k : κ) :
    group key (xs.filter fun a => key a = k) k = group key xs k := by
  simp only [group, List.filter_filter]
  congr 1; funext a; by_cases h : key a = k <;> simp [h]

omit [DecidableEq α] in
theorem mem_keys_filter (key : α → κ) (xs : List α) (k : κ) :
    k ∈ (xs.filter fun a => key a = k).map key ↔ k ∈ xs.map key := by
  simp only [List.mem_map, List.mem_filter, decide_eq_true_eq]
  constructor
  · rintro ⟨a, ⟨ha, _⟩, rfl⟩; exact ⟨a, ha, rfl⟩
  · rintro ⟨a, ha, rfl⟩; exact ⟨a, ⟨ha, rfl⟩, rfl⟩

omit [DecidableEq α] in
/-- Grouping is key-local, with its key column as the output key. -/
theorem groupAgg_local (key : α → κ) (f : List α → γ) :
    KeyLocal (groupAgg key f) key Prod.fst := by
  intro xs b
  rw [count_groupAgg, count_groupAgg, group_filter]
  simp only [mem_keys_filter]

theorem sameCounts_filter {xs ys : List α} (h : SameCounts xs ys) (p : α → Bool) :
    SameCounts (xs.filter p) (ys.filter p) := by
  intro a; rw [count_filter_ite, count_filter_ite, h a]

omit [DecidableEq κ] in
theorem mem_keys_of_sameCounts (key : α → κ) {xs ys : List α} (h : SameCounts xs ys) (k : κ) :
    k ∈ xs.map key ↔ k ∈ ys.map key := by
  simp only [List.mem_map]
  constructor
  · rintro ⟨a, ha, rfl⟩; exact ⟨a, (mem_of_sameCounts h a).mp ha, rfl⟩
  · rintro ⟨a, ha, rfl⟩; exact ⟨a, (mem_of_sameCounts h a).mpr ha, rfl⟩

/-- An aggregate that depends only on the rows of its group gives a count-invariant grouping. -/
theorem groupAgg_invariant (key : α → κ) (f : List α → γ)
    (hf : ∀ xs ys, SameCounts xs ys → f xs = f ys) : CountInvariant (groupAgg key f) := by
  intro xs ys h b
  rw [count_groupAgg, count_groupAgg,
    hf (group key xs b.1) (group key ys b.1) (sameCounts_filter h _)]
  simp only [mem_keys_of_sameCounts key h]

end Group

section Distinct

variable {α : Type} [DecidableEq α]

theorem count_dedup (l : List α) (b : α) : (dedup l).count b = if b ∈ l then 1 else 0 := by
  rw [(nodup_dedup l).count]
  simp only [mem_dedup]

/-- `distinct` is key-local, with the whole row as its key. -/
theorem dedup_local : KeyLocal (dedup (α := α)) id id := by
  intro xs b
  simp only [count_dedup, List.mem_filter, id, decide_eq_true_eq, and_true]

theorem dedup_invariant : CountInvariant (dedup (α := α)) := by
  intro xs ys h b
  simp only [count_dedup, mem_of_sameCounts h b]

end Distinct

section Partition

variable {α β κ : Type} [DecidableEq α] [DecidableEq β] [DecidableEq κ]

/-- An operator that computes the rows of each key from the input rows of that key: windows. -/
def partitioned (key : α → κ) (g : κ → List α → List β) (xs : List α) : List β :=
  (dedup (xs.map key)).flatMap fun k => g k (group key xs k)

omit [DecidableEq α] in
private theorem count_flatMap_keys (outKey : β → κ) (h : κ → List β)
    (hk : ∀ k, ∀ b ∈ h k, outKey b = k) (L : List κ) (hn : L.Nodup) (b : β) :
    (L.flatMap h).count b = if outKey b ∈ L then (h (outKey b)).count b else 0 := by
  induction L with
  | nil => simp
  | cons k L ih =>
    rw [List.nodup_cons] at hn
    rw [List.flatMap_cons, List.count_append, ih hn.2]
    by_cases hb : outKey b = k
    · subst hb; simp [hn.1]
    · have : (h k).count b = 0 := List.count_eq_zero.mpr fun hm => hb (hk k b hm)
      simp [this, hb]

omit [DecidableEq α] in
theorem count_partitioned (key : α → κ) (outKey : β → κ) (g : κ → List α → List β)
    (hk : ∀ k ys, ∀ b ∈ g k ys, outKey b = k) (xs : List α) (b : β) :
    (partitioned key g xs).count b =
      if outKey b ∈ xs.map key then (g (outKey b) (group key xs (outKey b))).count b else 0 := by
  unfold partitioned
  rw [count_flatMap_keys outKey (fun k => g k (group key xs k)) (fun k => hk k _) _ (nodup_dedup _)]
  simp only [mem_dedup]

omit [DecidableEq α] in
/-- Window functions are key-local when every row keeps the key its windows are partitioned by. -/
theorem partitioned_local (key : α → κ) (outKey : β → κ) (g : κ → List α → List β)
    (hk : ∀ k ys, ∀ b ∈ g k ys, outKey b = k) : KeyLocal (partitioned key g) key outKey := by
  intro xs b
  rw [count_partitioned key outKey g hk, count_partitioned key outKey g hk, group_filter]
  simp only [mem_keys_filter]

/-- Window functions that depend only on the rows of their partition, not on their order. -/
theorem partitioned_invariant (key : α → κ) (outKey : β → κ) (g : κ → List α → List β)
    (hk : ∀ k ys, ∀ b ∈ g k ys, outKey b = k)
    (hg : ∀ k xs ys, SameCounts xs ys → SameCounts (g k xs) (g k ys)) :
    CountInvariant (partitioned key g) := by
  intro xs ys h b
  have hgroup : SameCounts (group key xs (outKey b)) (group key ys (outKey b)) :=
    sameCounts_filter h _
  rw [count_partitioned key outKey g hk, count_partitioned key outKey g hk, hg _ _ _ hgroup b]
  simp only [mem_keys_of_sameCounts key h]

end Partition

section Merge

variable {α κ γ : Type} [DecidableEq α] [DecidableEq κ] [DecidableEq γ]

/-- An aggregate with a merge: its value over two bags is the merge of its values over each. -/
structure Merges (f : List α → γ) (m : γ → γ → γ) : Prop where
  append : ∀ xs ys, f (xs ++ ys) = m (f xs) (f ys)
  empty : ∀ y, m (f []) y = y

/--
The rows an insert-only change gives for the keys it inserts: the merge of each key's stored
value (`stored k`, from the model's table) with the aggregate of its inserted rows, or that
aggregate alone for a new key.
-/
def mergeRows (key : α → κ) (f : List α → γ) (m : γ → γ → γ) (stored : κ → Option γ)
    (adds : List α) : List (κ × γ) :=
  (dedup (adds.map key)).map fun k =>
    (k, match stored k with
      | some v => m v (f (group key adds k))
      | none => f (group key adds k))

/--
Merging equals recomputing the inserted keys: with the new input the old input plus the inserted
rows, and each key's stored value the aggregate of its old rows (none for a key without rows), the
merged rows are the grouping's new rows of the inserted keys.
-/
theorem mergeRows_correct (key : α → κ) (f : List α → γ) (m : γ → γ → γ) (hm : Merges f m)
    (hf : ∀ xs ys, SameCounts xs ys → f xs = f ys) (old adds new : List α)
    (hn : SameCounts new (old ++ adds)) (stored : κ → Option γ)
    (hs : ∀ k, stored k = if k ∈ old.map key then some (f (group key old k)) else none)
    (b : κ × γ) :
    (mergeRows key f m stored adds).count b =
      (ofKeys Prod.fst (dedup (adds.map key)) (groupAgg key f new)).count b := by
  unfold mergeRows ofKeys
  rw [count_map_nodup _ _ (nodup_dedup _), count_filter_ite, count_groupAgg]
  simp only [mem_dedup, decide_eq_true_eq]
  have hg : f (group key new b.1) = f (group key old b.1 ++ group key adds b.1) := by
    apply hf
    have := sameCounts_filter hn (fun a => key a = b.1)
    simpa [group, List.filter_append] using this
  rw [hg, hm.append, hs]
  by_cases ha : b.1 ∈ adds.map key
  · have hnew : b.1 ∈ new.map key := by
      rw [mem_keys_of_sameCounts key hn, List.map_append, List.mem_append]; exact Or.inr ha
    by_cases ho : b.1 ∈ old.map key
    · simp [ha, hnew, ho]
    · have he : group key old b.1 = [] := by
        simp only [group, List.filter_eq_nil_iff, decide_eq_true_eq]
        intro a hao hk; exact ho (hk ▸ List.mem_map_of_mem hao)
      simp [ha, hnew, ho, he, hm.empty]
  · simp [ha]

omit [DecidableEq α] in
/-- `count(*)` merges by adding. -/
theorem count_merges : Merges (List.length (α := α)) (· + ·) :=
  ⟨fun xs ys => List.length_append, fun y => by simp⟩

/-- Adds two SQL values: NULL is the sum of no values, so it adds as zero. -/
def addNull : Option Int → Option Int → Option Int
  | none, y => y
  | x, none => x
  | some x, some y => some (x + y)

/-- SQL's `sum(g)`: the sum of the non-NULL values, NULL when there is none. -/
def sumNull (g : α → Option Int) : List α → Option Int
  | [] => none
  | a :: l => addNull (g a) (sumNull g l)

theorem addNull_assoc (x y z : Option Int) :
    addNull (addNull x y) z = addNull x (addNull y z) := by
  cases x <;> cases y <;> cases z <;> simp [addNull, Int.add_assoc]

omit [DecidableEq α] in
theorem sum_merges (g : α → Option Int) : Merges (sumNull g) addNull := by
  refine ⟨fun xs ys => ?_, fun y => by cases y <;> rfl⟩
  induction xs with
  | nil => simp only [List.nil_append, sumNull]; cases sumNull g ys <;> rfl
  | cons a l ih => simp only [List.cons_append, sumNull, ih, addNull_assoc]

/-- The larger of two SQL values, NULL being no value. -/
def maxNull : Option Int → Option Int → Option Int
  | none, y => y
  | x, none => x
  | some x, some y => some (max x y)

/-- SQL's `max(g)`: the largest non-NULL value, NULL when there is none. -/
def maxOf (g : α → Option Int) : List α → Option Int
  | [] => none
  | a :: l => maxNull (g a) (maxOf g l)

theorem maxNull_assoc (x y z : Option Int) :
    maxNull (maxNull x y) z = maxNull x (maxNull y z) := by
  cases x <;> cases y <;> cases z <;> simp [maxNull, Int.max_assoc]

omit [DecidableEq α] in
theorem max_merges (g : α → Option Int) : Merges (maxOf g) maxNull := by
  refine ⟨fun xs ys => ?_, fun y => by cases y <;> rfl⟩
  induction xs with
  | nil => simp only [List.nil_append, maxOf]; cases maxOf g ys <;> rfl
  | cons a l ih => simp only [List.cons_append, maxOf, ih, maxNull_assoc]

end Merge

end Wvlet.Incremental
