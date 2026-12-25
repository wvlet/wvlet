/-
Licensed under the Apache License, Version 2.0.

Reading a keyed (OLTP) table by the build keys of a hash join (`keyed_join_filters` in the engine,
`KeyFilters.joinAccessOf` in the runner). The scan doesn't read the table and test each row, as in
`Probe.lean`. It reads once per key: a point get, the range of a key prefix, or an index lookup.
Here a row's `key` is the value of the columns the reads fix, and one read returns the rows with
that value.

Reading each of a list of distinct keys gives the same bag of rows as filtering the table by the
list (`readKeys_perm`), so by `probe_left` and `probe_right` the join keeps its rows
(`keyed_probe`). A key listed twice returns its rows twice (`readKeys_dup_unsound`), so the reads
must drop duplicates. A condition on the same columns may remove keys before they are read
(`readKeys_filter`): the values of a static filter and of the build intersect.
-/
import WvletFormal.JoinKeyFilter.Probe

namespace Wvlet.JoinKeyFilter

/-- The rows one read returns: those whose key is `k`. A NULL key is never read. -/
def readKey (rs : List Row) (k : Int) : List Row := rs.filter fun r => r.key == some k

/-- One read per key of `ks`. -/
def readKeys (rs : List Row) (ks : List Int) : List Row := ks.flatMap (readKey rs)

/-- The filter that keeps the rows whose key is in `ks`. -/
def inKeys (ks : List Int) : Pred := fun v =>
  match v with
  | none => .ff
  | some a => if a ∈ ks then .tt else .ff

theorem holds_inKeys (ks : List Int) (v : Val) :
    holds (inKeys ks) v = true ↔ ∃ a, v = some a ∧ a ∈ ks := by
  cases v with
  | none => simp [holds, inKeys]
  | some a => by_cases h : a ∈ ks <;> simp [holds, inKeys, h]

theorem count_readKey (rs : List Row) (k : Int) (r : Row) :
    (readKey rs k).count r = if r.key = some k then rs.count r else 0 := by
  unfold readKey
  by_cases h : r.key = some k
  · rw [List.count_filter (by simp [h])]; simp [h]
  · simp only [h, ite_false]
    exact List.count_eq_zero.mpr (fun hm => h (by simpa using (List.mem_filter.mp hm).2))

theorem count_readKeys (rs : List Row) (r : Row) :
    ∀ ks : List Int, ks.Nodup →
      (readKeys rs ks).count r = if ∃ a, r.key = some a ∧ a ∈ ks then rs.count r else 0
  | [], _ => by simp [readKeys]
  | k :: ks, hn => by
    have hk := (List.nodup_cons.mp hn).1
    have ih := count_readKeys rs r ks (List.nodup_cons.mp hn).2
    unfold readKeys at *
    rw [List.flatMap_cons, List.count_append, ih, count_readKey]
    by_cases h : r.key = some k
    · simp [h, hk]
    · by_cases h2 : ∃ a, r.key = some a ∧ a ∈ ks
      · obtain ⟨a, ha, hm⟩ := h2
        have hne : ¬ a = k := fun e => h (by rw [ha, e])
        simp [ha, hm, hne]
      · have h3 : ¬ ∃ a, r.key = some a ∧ a ∈ k :: ks := by
          rintro ⟨a, ha, hm⟩
          rcases List.mem_cons.mp hm with rfl | hm
          · exact h ha
          · exact h2 ⟨a, ha, hm⟩
        simp only [h, h2, h3, ite_false]

/-- Reading each of a list of distinct keys gives the rows that the key filter keeps, as a bag. -/
theorem readKeys_perm (rs : List Row) (ks : List Int) (hn : ks.Nodup) :
    (readKeys rs ks).Perm (keep (inKeys ks) rs) := by
  rw [List.perm_iff_count]
  intro r
  rw [count_readKeys rs r ks hn]
  unfold keep
  by_cases h : holds (inKeys ks) r.key = true
  · rw [List.count_filter (by simpa using h), ite_eq_left ((holds_inKeys ks r.key).mp h)]
  · rw [ite_eq_right (fun hx => h ((holds_inKeys ks r.key).mpr hx))]
    exact (List.count_eq_zero.mpr (fun hm => h (by simpa using (List.mem_filter.mp hm).2))).symm

/-- Every non-NULL key of `rs` is in `ks`, as when `ks` are a build's keys. -/
def KeysOf (ks : List Int) (rs : List Row) : Prop := ∀ r ∈ rs, ∀ a : Int, r.key = some a → a ∈ ks

theorem covers_inKeys {ks : List Int} {rs : List Row} (h : KeysOf ks rs) :
    Covers (inKeys ks) rs :=
  fun r hr a ha => (holds_inKeys ks (some a)).mpr ⟨a, rfl, h r hr a ha⟩

/-- Inner and semi joins: reading the left (probe) input by the right input's distinct keys keeps
the join's rows, as a bag. The other probe inputs follow from `readKeys_perm` in the same way, with
`probe_left_of_right` and `probe_right`. -/
theorem keyed_probe (θ : Residual) (k : Kind) (hk : k = .inner ∨ k = .semi) (ls rs : List Row)
    (ks : List Int) (hn : ks.Nodup) (hc : KeysOf ks rs) :
    (join θ k (readKeys ls ks) rs).Perm (join θ k ls rs) := by
  rw [← probe_left θ (inKeys ks) k hk rs (covers_inKeys hc) ls]
  have hjoin : ∀ xs, join θ k xs rs = xs.flatMap fun l => rowsOf k l (matching θ rs l) := by
    intro xs; rcases hk with rfl | rfl <;> rfl
  rw [hjoin, hjoin]
  exact (readKeys_perm ls ks hn).flatMap_right _

/-- Dropping the keys that fail a condition `q` before reading gives the rows that pass it. -/
theorem readKeys_filter (rs : List Row) (q : Int → Bool) :
    ∀ ks : List Int,
      readKeys rs (ks.filter q) = (readKeys rs ks).filter fun r => r.key.any q
  | [] => rfl
  | k :: ks => by
    have ih := readKeys_filter rs q ks
    have hone : (readKey rs k).filter (fun r => r.key.any q) = if q k then readKey rs k else [] := by
      unfold readKey
      rw [List.filter_filter]
      by_cases hq : q k = true
      · rw [ite_eq_left hq]
        congr 1; funext r
        by_cases h : r.key = some k <;> simp [h, hq]
      · rw [ite_eq_right hq, List.filter_eq_nil_iff]
        intro r _ hx
        simp only [Bool.and_eq_true, beq_iff_eq] at hx
        rw [hx.2] at hx
        exact hq (by simpa using hx.1)
    unfold readKeys at *
    rw [List.flatMap_cons, List.filter_append, hone, ← ih]
    by_cases hq : q k = true <;> simp [hq]

/-- A key listed twice returns its rows twice. -/
theorem readKeys_dup_unsound :
    ¬ (readKeys [⟨some 1, 0⟩] [1, 1]).Perm (keep (inKeys [1, 1]) [⟨some 1, 0⟩]) := by
  decide

end Wvlet.JoinKeyFilter
