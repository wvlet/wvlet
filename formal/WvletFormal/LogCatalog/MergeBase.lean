/-
Licensed under the Apache License, Version 2.0.

Merge bases of L-Store branches (plans/2026-12-17-lstore-workspaces-phase4.md). Each branch's log is
linear, and `MergeFrom` records add edges between logs, so the history is a DAG of `(branch, seq)`.

- `Rec`: a version with its parents, all older: the version before it on its branch (the fork, for a
  branch's first version) and the sources of its `MergeFrom` records. A history lists records newest
  first; `WF` is what the logs guarantee. `anc h n m`: `n` is `m` or an ancestor of it.
- `clock h m c`: the newest seq of branch `c`'s log among `m`'s ancestors, 0 for none. It is the
  parents' pointwise maximum plus the version itself. `anc_iff`: the ancestors of `m` are exactly
  the versions its clock covers, since a log is linear.
- `delta` / `join_delta`: a `MergeFrom` records the source's clock only where it exceeds the
  target's, and the target's clock after the merge is the same, so a head's clock is computed from
  its own log.
- `cands`: the pointwise minimum of two clocks. `cand_common`: each candidate is a common ancestor;
  `common_below`: every common ancestor is an ancestor of a candidate.
- `base`: the candidate that every candidate is an ancestor of. `base_lowest`: it is a common
  ancestor, and every common ancestor is an ancestor of it. `base_none`: without one, no lowest
  common ancestor exists. With some candidate the merge is criss-cross and fails; with none, the
  heads share only the empty version 0, which is then the base.
- `base_commit_stable`: a plain commit on the target, after a target version that covers what the
  source names of its log, keeps the base. A `MergeFrom` may move it, so a merge commits only when
  no other one landed on the target since the version it read.
- Retention: a pass caps the floor of branch `c`'s log at `clock x c` for every other live branch
  `x`. `cand_pinned`: each candidate on a live branch's log is such a pin, and `pins_keep`: as
  clocks only grow (`clock_mono`), the floor of a pass stays at or below every later candidate of
  two branches that were live at it. A log a head named no version of at the pass has no pin from
  it; the first version it names later was retained when it was merged. A branch created after the
  pass at an old version isn't covered: its base may have expired, and its merge is then two-way.
-/

namespace Wvlet.LogCatalog.MergeBase

/-- A version: the branch whose log holds it, and its seq (from 1). -/
abbrev Node := Nat × Nat

structure Rec where
  node : Node
  parents : List Node

/-- Versions committed on every branch, newest first. -/
abbrev History := List Rec

def nodes (h : History) : List Node := h.map (·.node)

/-- `n` is `m` or an ancestor of it. -/
def anc : History → Node → Node → Prop
  | [], _, _ => False
  | r :: h, n, m => if m = r.node then n = m ∨ ∃ p ∈ r.parents, anc h n p else anc h n m

/-- The greatest of `f` over `ps`, 0 for none. -/
def maxOf (ps : List Node) (f : Node → Nat) : Nat := ps.foldr (fun p a => max (f p) a) 0

/-- The newest seq of branch `c`'s log among the ancestors of `m`. -/
def clock : History → Node → Nat → Nat
  | [], _, _ => 0
  | r :: h, m, c =>
    if m = r.node then (if c = m.1 then m.2 else maxOf r.parents fun p => clock h p c)
    else clock h m c

/-- What the logs guarantee: parents are older versions, a branch's seqs grow, and a version's
parents include the one before it on its branch, if the branch has one. -/
def WF : History → Prop
  | [] => True
  | r :: h =>
    WF h ∧ 1 ≤ r.node.2 ∧ (∀ p ∈ r.parents, p ∈ nodes h) ∧
      (∀ s, (r.node.1, s) ∈ nodes h →
        s < r.node.2 ∧ ∃ s', s ≤ s' ∧ (r.node.1, s') ∈ r.parents)

theorem le_maxOf {ps : List Node} {f : Node → Nat} {p : Node} (hp : p ∈ ps) : f p ≤ maxOf ps f := by
  induction ps with
  | nil => simp at hp
  | cons q ps ih =>
    simp only [maxOf, List.foldr_cons] at *
    rcases List.mem_cons.mp hp with rfl | hp
    · exact Nat.le_max_left _ _
    · exact Nat.le_trans (ih hp) (Nat.le_max_right _ _)

theorem maxOf_mem (ps : List Node) (f : Node → Nat) : maxOf ps f = 0 ∨ ∃ p ∈ ps, f p = maxOf ps f := by
  induction ps with
  | nil => exact Or.inl rfl
  | cons q ps ih =>
    simp only [maxOf, List.foldr_cons] at *
    rcases Nat.le_total (f q) (List.foldr (fun p a => max (f p) a) 0 ps) with hle | hle
    · rw [Nat.max_eq_right hle]
      rcases ih with h | ⟨p, hp, h⟩
      · exact Or.inl h
      · exact Or.inr ⟨p, List.mem_cons_of_mem _ hp, h⟩
    · rw [Nat.max_eq_left hle]
      exact Or.inr ⟨q, List.mem_cons_self, rfl⟩

theorem fresh {r : Rec} {h : History} (wf : WF (r :: h)) : r.node ∉ nodes h := by
  intro hm
  exact Nat.lt_irrefl _ (wf.2.2.2 r.node.2 hm).1

theorem mem_ne {r : Rec} {h : History} (wf : WF (r :: h)) {m : Node} (hm : m ∈ nodes h) :
    m ≠ r.node := fun e => fresh wf (e ▸ hm)

theorem anc_refl (h : History) (m : Node) (hm : m ∈ nodes h) : anc h m m := by
  induction h with
  | nil => simp [nodes] at hm
  | cons r h ih =>
    unfold anc
    split
    · exact Or.inl rfl
    · rename_i hne
      rcases List.mem_cons.mp (show m ∈ r.node :: nodes h from hm) with he | hm
      · exact absurd he hne
      · exact ih hm

/-- Both ends of an ancestry are versions of the history. -/
theorem anc_mem (h : History) : ∀ (n m : Node), anc h n m → n ∈ nodes h ∧ m ∈ nodes h := by
  induction h with
  | nil => intro n m ha; exact ha.elim
  | cons r h ih =>
    intro n m ha
    unfold anc at ha
    simp only [nodes, List.map_cons, List.mem_cons]
    split at ha
    · rename_i he
      rcases ha with rfl | ⟨p, _, ha⟩
      · exact ⟨Or.inl he, Or.inl he⟩
      · exact ⟨Or.inr (ih n p ha).1, Or.inl he⟩
    · exact ⟨Or.inr (ih n m ha).1, Or.inr (ih n m ha).2⟩

theorem anc_trans (h : History) (wf : WF h) :
    ∀ (a b c : Node), anc h a b → anc h b c → anc h a c := by
  induction h with
  | nil => intro a b c ha _; exact ha.elim
  | cons r h ih =>
    intro a b c hab hbc
    unfold anc at hbc ⊢
    split
    · rename_i hc
      rw [ite_eq_left hc] at hbc
      rcases hbc with rfl | ⟨p, hp, hbp⟩
      · unfold anc at hab
        rwa [ite_eq_left hc] at hab
      · have hb := mem_ne wf (anc_mem h b p hbp).1
        unfold anc at hab
        rw [ite_eq_right hb] at hab
        exact Or.inr ⟨p, hp, ih wf.1 a b p hab hbp⟩
    · rename_i hc
      rw [ite_eq_right hc] at hbc
      have hb := mem_ne wf (anc_mem h b c hbc).1
      unfold anc at hab
      rw [ite_eq_right hb] at hab
      exact ih wf.1 a b c hab hbc

/-- Versions of one branch are ancestors of its later ones. -/
theorem anc_linear (h : History) (wf : WF h) :
    ∀ (b s s' : Nat), (b, s) ∈ nodes h → (b, s') ∈ nodes h → s ≤ s' → anc h (b, s) (b, s') := by
  induction h with
  | nil => intro b s s' hm; simp [nodes] at hm
  | cons r h ih =>
    intro b s s' hs hs' hle
    by_cases he' : (b, s') = r.node
    · unfold anc
      rw [ite_eq_left he']
      rcases List.mem_cons.mp (show (b, s) ∈ r.node :: nodes h from hs) with he | hs
      · exact Or.inl (he.trans he'.symm)
      · have hb : r.node.1 = b := by rw [← he']
        obtain ⟨_, t, hst, ht⟩ := wf.2.2.2 s (hb ▸ hs)
        rw [hb] at ht
        exact Or.inr ⟨(b, t), ht, ih wf.1 b s t hs (wf.2.2.1 _ ht) hst⟩
    · have hs'' : (b, s') ∈ nodes h := by
        rcases List.mem_cons.mp (show (b, s') ∈ r.node :: nodes h from hs') with he | hm
        · exact absurd he he'
        · exact hm
      have hne : (b, s) ≠ r.node := by
        intro he
        have hb : r.node.1 = b := by rw [← he]
        have hlt := (wf.2.2.2 s' (hb ▸ hs'')).1
        have : r.node.2 = s := by rw [← he]
        omega
      have hsm : (b, s) ∈ nodes h := by
        rcases List.mem_cons.mp (show (b, s) ∈ r.node :: nodes h from hs) with he | hm
        · exact absurd he hne
        · exact hm
      unfold anc
      rw [ite_eq_right he']
      exact ih wf.1 b s s' hsm hs'' hle

/-- A clock's entry is an ancestor. -/
theorem clock_anc (h : History) (wf : WF h) :
    ∀ (m : Node) (c : Nat), m ∈ nodes h → 1 ≤ clock h m c → anc h (c, clock h m c) m := by
  induction h with
  | nil => intro m c hm; simp [nodes] at hm
  | cons r h ih =>
    intro m c hm h1
    unfold clock at h1 ⊢
    unfold anc
    split
    · rename_i he
      rw [ite_eq_left he] at h1
      split
      · rename_i hc
        exact Or.inl (by rw [hc])
      · rename_i hc
        rw [ite_eq_right hc] at h1
        rcases maxOf_mem r.parents (fun p => clock h p c) with h0 | ⟨p, hp, hmax⟩
        · omega
        · refine Or.inr ⟨p, hp, ?_⟩
          rw [← hmax]
          exact ih wf.1 p c (wf.2.2.1 p hp) (by omega)
    · rename_i he
      rw [ite_eq_right he] at h1
      rcases List.mem_cons.mp (show m ∈ r.node :: nodes h from hm) with hm | hm
      · exact absurd hm he
      · exact ih wf.1 m c hm h1

/-- An ancestor is covered by the clock. -/
theorem anc_clock (h : History) (wf : WF h) :
    ∀ (n m : Node), anc h n m → n.2 ≤ clock h m n.1 := by
  induction h with
  | nil => intro n m ha; exact ha.elim
  | cons r h ih =>
    intro n m ha
    unfold anc at ha
    unfold clock
    split
    · rename_i he
      rw [ite_eq_left he] at ha
      split
      · rename_i hc
        rcases ha with rfl | ⟨p, _, hap⟩
        · exact Nat.le_refl _
        · have hn := (anc_mem h n p hap).1
          have hb : r.node.1 = n.1 := by rw [hc, he]
          have := (wf.2.2.2 n.2 (by rw [hb]; exact hn)).1
          rw [he]
          omega
      · rename_i hc
        rcases ha with rfl | ⟨p, hp, hap⟩
        · exact absurd rfl hc
        · exact Nat.le_trans (ih wf.1 n p hap) (le_maxOf (f := fun p => clock h p n.1) hp)
    · rename_i he
      rw [ite_eq_right he] at ha
      exact ih wf.1 n m ha

/-- The ancestors of `m` are the versions its clock covers. -/
theorem anc_iff (h : History) (wf : WF h) (n m : Node) (hn : n ∈ nodes h) (hm : m ∈ nodes h)
    (h1 : 1 ≤ n.2) : anc h n m ↔ n.2 ≤ clock h m n.1 := by
  constructor
  · exact anc_clock h wf n m
  · intro hle
    have ha := clock_anc h wf m n.1 hm (by omega)
    exact anc_trans h wf _ _ _
      (anc_linear h wf n.1 n.2 _ hn (anc_mem h _ _ ha).1 hle) ha

/-- A descendant's clock is at least its ancestor's. -/
theorem clock_mono (h : History) (wf : WF h) (n m : Node) (ha : anc h n m) (c : Nat) :
    clock h n c ≤ clock h m c := by
  by_cases h0 : 1 ≤ clock h n c
  · have hn := clock_anc h wf n c (anc_mem h n m ha).1 h0
    exact anc_clock h wf _ _ (anc_trans h wf _ _ _ hn ha)
  · omega

/-! ### What a `MergeFrom` records -/

/-- The source's clock where it exceeds the target's. -/
def delta (source target : Nat → Nat) : Nat → Nat :=
  fun c => if target c < source c then source c else 0

/-- Joining the recorded part gives the target the same clock as joining the whole of it. -/
theorem join_delta (source target : Nat → Nat) (c : Nat) :
    max (target c) (delta source target c) = max (target c) (source c) := by
  unfold delta
  split <;> omega

/-! ### The merge base -/

/-- The pointwise minimum of two clocks over the branches `bs`. -/
def cands (h : History) (bs : List Nat) (a b : Node) : List Node :=
  (bs.map fun c => (c, min (clock h a c) (clock h b c))).filter fun n => decide (1 ≤ n.2)

/-- The candidate whose clock covers every candidate. -/
def base (h : History) (bs : List Nat) (a b : Node) : Option Node :=
  let cs := cands h bs a b
  cs.find? fun x => cs.all fun y => decide (y.2 ≤ clock h x y.1)

theorem mem_cands {h : History} {bs : List Nat} {a b n : Node} :
    n ∈ cands h bs a b ↔ n.1 ∈ bs ∧ n.2 = min (clock h a n.1) (clock h b n.1) ∧ 1 ≤ n.2 := by
  simp only [cands, List.mem_filter, List.mem_map, decide_eq_true_eq]
  constructor
  · rintro ⟨⟨c, hc, rfl⟩, h1⟩
    exact ⟨hc, rfl, h1⟩
  · rintro ⟨hb, he, h1⟩
    exact ⟨⟨n.1, hb, by rw [← he]⟩, h1⟩

/-- Each candidate is a common ancestor. -/
theorem cand_common (h : History) (wf : WF h) (bs : List Nat) (a b n : Node) (ha : a ∈ nodes h)
    (hb : b ∈ nodes h) (hn : n ∈ cands h bs a b) : anc h n a ∧ anc h n b := by
  obtain ⟨_, he, h1⟩ := mem_cands.mp hn
  have hmem : n ∈ nodes h := by
    rcases Nat.le_total (clock h a n.1) (clock h b n.1) with hle | hle
    · have : n = (n.1, clock h a n.1) := Prod.ext rfl (by simp only; omega)
      rw [this]
      exact (anc_mem h _ _ (clock_anc h wf a n.1 ha (by omega))).1
    · have : n = (n.1, clock h b n.1) := Prod.ext rfl (by simp only; omega)
      rw [this]
      exact (anc_mem h _ _ (clock_anc h wf b n.1 hb (by omega))).1
  exact ⟨(anc_iff h wf n a hmem ha h1).mpr (by omega),
    (anc_iff h wf n b hmem hb h1).mpr (by omega)⟩

/-- Every common ancestor is an ancestor of the candidate on its branch. -/
theorem common_below (h : History) (wf : WF h) (bs : List Nat) (a b n : Node) (hbs : n.1 ∈ bs)
    (h1 : 1 ≤ n.2) (ha : anc h n a) (hb : anc h n b) : ∃ x ∈ cands h bs a b, anc h n x := by
  have la := anc_clock h wf n a ha
  have lb := anc_clock h wf n b hb
  have hx : (n.1, min (clock h a n.1) (clock h b n.1)) ∈ cands h bs a b :=
    mem_cands.mpr ⟨hbs, rfl, by simp only; omega⟩
  refine ⟨_, hx, ?_⟩
  have hm := (anc_mem h _ _ (cand_common h wf bs a b _ (anc_mem h _ _ ha).2
    (anc_mem h _ _ hb).2 hx).1).1
  exact anc_linear h wf n.1 n.2 _ (anc_mem h _ _ ha).1 hm (by omega)

/-- The merge base is a common ancestor that every common ancestor is an ancestor of. -/
theorem base_lowest (h : History) (wf : WF h) (bs : List Nat) (a b x : Node) (ha : a ∈ nodes h)
    (hb : b ∈ nodes h) (hx : base h bs a b = some x) :
    anc h x a ∧ anc h x b ∧
      ∀ n : Node, n.1 ∈ bs → 1 ≤ n.2 → anc h n a → anc h n b → anc h n x := by
  have hmem := List.mem_of_find?_eq_some hx
  have hall := List.find?_some hx
  simp only [List.all_eq_true, decide_eq_true_eq] at hall
  have hc := cand_common h wf bs a b x ha hb hmem
  refine ⟨hc.1, hc.2, ?_⟩
  intro n hbs h1 hna hnb
  obtain ⟨y, hy, hny⟩ := common_below h wf bs a b n hbs h1 hna hnb
  have hyn := (anc_mem h _ _ (cand_common h wf bs a b y ha hb hy).1).1
  exact anc_trans h wf _ _ _ hny
    ((anc_iff h wf y x hyn (anc_mem h _ _ hc.1).1 (mem_cands.mp hy).2.2).mpr (hall y hy))

/-- Without a merge base, no common ancestor `g` is one that every other is an ancestor of. -/
theorem base_none (h : History) (wf : WF h) (bs : List Nat) (a b : Node) (ha : a ∈ nodes h)
    (hb : b ∈ nodes h) (hx : base h bs a b = none) (g : Node) (hg : g.1 ∈ bs) (h1 : 1 ≤ g.2)
    (hga : anc h g a) (hgb : anc h g b)
    (hlow : ∀ n : Node, anc h n a → anc h n b → anc h n g) : False := by
  obtain ⟨y, hy, hgy⟩ := common_below h wf bs a b g hg h1 hga hgb
  have hn := List.find?_eq_none.mp hx y hy
  apply hn
  simp only [List.all_eq_true, decide_eq_true_eq]
  intro z hz
  have hc := cand_common h wf bs a b z ha hb hz
  exact anc_clock h wf z y (anc_trans h wf _ _ _ (hlow z hc.1 hc.2) hgy)

theorem find?_congr_mem {α : Type} (l : List α) (p q : α → Bool) (h : ∀ x ∈ l, p x = q x) :
    l.find? p = l.find? q := by
  induction l with
  | nil => rfl
  | cons x l ih =>
    simp only [List.find?_cons, h x List.mem_cons_self,
      ih fun y hy => h y (List.mem_cons_of_mem _ hy)]

/-- A plain commit `r` on the target's head `o` keeps the base with source `b`, when `o` covers what
`b` names of the target's log: the source was read first. -/
theorem base_commit_stable (r : Rec) (h : History) (wf : WF (r :: h)) (bs : List Nat) (o b : Node)
    (hb : b ∈ nodes h) (ho : o ∈ nodes h) (hp : r.parents = [o]) (hr : r.node.1 = o.1)
    (hcov : clock h b o.1 ≤ clock h o o.1) : base (r :: h) bs r.node b = base h bs o b := by
  have old : ∀ m ∈ nodes h, ∀ c, clock (r :: h) m c = clock h m c := by
    intro m hm c
    rw [clock, ite_eq_right (mem_ne wf hm)]
  have hself : clock h o o.1 ≤ r.node.2 := by
    by_cases h1 : 1 ≤ clock h o o.1
    · have hm := (anc_mem h _ _ (clock_anc h wf.1 o o.1 ho h1)).1
      exact Nat.le_of_lt (wf.2.2.2 _ (by rw [hr]; exact hm)).1
    · omega
  have hc : cands (r :: h) bs r.node b = cands h bs o b := by
    unfold cands
    congr 1
    apply List.map_congr_left
    intro c _
    rw [old b hb c]
    by_cases hct : c = o.1
    · subst hct
      have : clock (r :: h) r.node o.1 = r.node.2 := by simp [clock, hr]
      rw [this]
      congr 1
      omega
    · have : clock (r :: h) r.node c = clock h o c := by simp [clock, hr, hct, hp, maxOf]
      rw [this]
  unfold base
  simp only [hc]
  apply find?_congr_mem
  intro x hx
  have hxm := (anc_mem h _ _ (cand_common h wf.1 bs o b x ho hb hx).1).1
  simp only [old x hxm]

/-! ### Retention of merge bases -/

/-- `head x` is branch `x`'s latest version: its own newest, or its fork while it has none. -/
def IsHead (h : History) (x : Nat) (v : Node) : Prop :=
  v ∈ nodes h ∧ ∀ s, (x, s) ∈ nodes h → s ≤ clock h v x

/-- A candidate of two live branches is the version a live branch other than its log's own names. -/
theorem cand_pinned (h : History) (wf : WF h) (bs : List Nat) (x y : Nat) (a b n : Node)
    (hxy : x ≠ y) (ha : IsHead h x a) (hb : IsHead h y b) (hn : n ∈ cands h bs a b) :
    (x ≠ n.1 ∧ n.2 = clock h a n.1) ∨ (y ≠ n.1 ∧ n.2 = clock h b n.1) := by
  obtain ⟨_, he, h1⟩ := mem_cands.mp hn
  have below : ∀ (z : Nat) (v w : Node), IsHead h z v → w ∈ nodes h → 1 ≤ clock h w z →
      clock h w z ≤ clock h v z := fun z v w hv hw h1 =>
    hv.2 _ (anc_mem h _ _ (clock_anc h wf w z hw h1)).1
  by_cases hx : x = n.1
  · right
    refine ⟨fun hy => hxy (hx.trans hy.symm), ?_⟩
    have := below n.1 a b (hx ▸ ha) hb.1 (by omega)
    omega
  · by_cases hy : y = n.1
    · left
      refine ⟨hx, ?_⟩
      have := below n.1 b a (hy ▸ hb) ha.1 (by omega)
      omega
    · rcases Nat.le_total (clock h a n.1) (clock h b n.1) with hle | hle
      · exact Or.inl ⟨hx, by omega⟩
      · exact Or.inr ⟨hy, by omega⟩

/-- A floor `f` of log `n.1` that a pass capped at the pins of the heads it read (`a₀` of branch
`x`, `b₀` of `y`) is at or below every later candidate of the two branches on that log. A head that
named no version of the log gave no pin; `hna` and `hnb` say the version it names later was retained
at `f`, as the merge that brought it in read it or a source head's pin held it. -/
theorem pins_keep (h : History) (wf : WF h) (bs : List Nat) (x y f : Nat) (a₀ b₀ a b n : Node)
    (hxy : x ≠ y) (ha₀ : anc h a₀ a) (hb₀ : anc h b₀ b) (ha : IsHead h x a) (hb : IsHead h y b)
    (hfa : x ≠ n.1 → 1 ≤ clock h a₀ n.1 → f ≤ clock h a₀ n.1)
    (hfb : y ≠ n.1 → 1 ≤ clock h b₀ n.1 → f ≤ clock h b₀ n.1)
    (hna : clock h a₀ n.1 = 0 → 1 ≤ clock h a n.1 → f ≤ clock h a n.1)
    (hnb : clock h b₀ n.1 = 0 → 1 ≤ clock h b n.1 → f ≤ clock h b n.1)
    (hn : n ∈ cands h bs a b) : f ≤ n.2 := by
  have h1 := (mem_cands.mp hn).2.2
  rcases cand_pinned h wf bs x y a b n hxy ha hb hn with ⟨hx, he⟩ | ⟨hy, he⟩
  · have := clock_mono h wf a₀ a ha₀ n.1
    by_cases h0 : clock h a₀ n.1 = 0
    · have := hna h0 (by omega)
      omega
    · have := hfa hx (by omega)
      omega
  · have := clock_mono h wf b₀ b hb₀ n.1
    by_cases h0 : clock h b₀ n.1 = 0
    · have := hnb h0 (by omega)
      omega
    · have := hfb hy (by omega)
      omega

/-! ### Histories built by events, as the traces run them -/

/-- A branch event: a fork of a new branch at another's head, a commit, or a commit on a branch that
records a merge of another's head, which does nothing when it is an ancestor already. -/
inductive Ev where
  | fork (branch source : Nat)
  | commit (branch : Nat)
  | merge (target source : Nat)

/-- The history, and each branch's head. Branch 0 is `main`. -/
structure State where
  hist : History
  heads : List (Nat × Node)

def State.head (s : State) (b : Nat) : Node := ((s.heads.find? (·.1 == b)).map (·.2)).getD (0, 0)

def State.add (s : State) (b : Nat) (sources : List Node) : State :=
  let n : Node := (b, (s.head b).2 + 1)
  let ps := (s.head b :: sources).filter fun p => decide (1 ≤ p.2)
  ⟨⟨n, ps⟩ :: s.hist, (b, n) :: s.heads.filter (·.1 != b)⟩

def step (s : State) : Ev → State
  | .fork c b => ⟨s.hist, (c, s.head b) :: s.heads⟩
  | .commit b => s.add b []
  | .merge t b =>
    let n := s.head b
    if n.2 ≤ clock s.hist (s.head t) n.1 then s else s.add t [n]

def run (evs : List Ev) : State := evs.foldl step ⟨[], [(0, (0, 0))]⟩

/-- The pins on branch `c`'s log: the version each other branch names. -/
def pins (s : State) (c : Nat) : List Nat :=
  (s.heads.filter (·.1 != c)).map (fun x => clock s.hist x.2 c) |>.filter (1 ≤ ·)

end Wvlet.LogCatalog.MergeBase
