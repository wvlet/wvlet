/-
Licensed under the Apache License, Version 2.0.

History marks: how a mirror tells that its store was replaced by an older copy.

Every commit of a store is in force under a mark, a random number that the store draws when it
opens; versions written before marks existed have mark 0. A store may be copied at any version, and
the copy, once opened, draws its own mark. So does a restart, which is a copy whose original never
commits again. The model keeps every store that was ever opened, since the original may go on too.

- `same_history`: two stores with the same nonzero mark at version m have the same log up to m.
- `marked_mirror_at_cursor`: a mirror that follows a store only when the store's mark at the
  mirror's version is the mirror's mark equals the snapshot of every such store at its version,
  whichever copies attempt cuts, and in whatever order (`mstep`).
- `stale_base`: a cut that compared another version or mark than the mirror's is rejected, so two
  live copies can't both land on what they read.

Assumptions: marks are never drawn twice (`Fresh`; they are random 63-bit numbers), a running
process is not cloned with its memory (each open draws), and a log has no archive that another copy
writes to. Mirrors and stores without marks are accepted as they are (`Agrees`).
-/
import WvletFormal.Oltp.Mirror

namespace Wvlet.Oltp.History

open Wvlet.Oltp Wvlet.Oltp.Mirror

variable {K V : Type}

/-- A committed version: the mark in force at it and its writes. -/
abbrev Entry (K V : Type) := Nat × Writes K V

/-- An open store: its log, and the mark its next commits are under. -/
structure Store (K V : Type) where
  log : List (Entry K V)
  mark : Nat

/-- The mark in force at version v: 0 at version 0, and unknown above the last version. -/
def markAt (log : List (Entry K V)) : Nat → Option Nat
  | 0 => some 0
  | v + 1 => log[v]?.map (·.1)

/-- No store holds or draws h. -/
def Fresh (w : List (Store K V)) (h : Nat) : Prop :=
  ∀ s ∈ w, s.mark ≠ h ∧ ∀ e ∈ s.log, e.1 ≠ h

/-- Every store ever opened. -/
inductive Reach : List (Store K V) → Prop where
  | init : Reach []
  /-- A store from before marks, with any log. -/
  | legacy {w} (log : List (Writes K V)) : Reach w → Reach (w ++ [⟨log.map ((0, ·)), 0⟩])
  /-- A copy of store s at version n is opened: a restored backup, a second host, or a restart. -/
  | opened {w} (s : Store K V) (n h : Nat) :
      Reach w → s ∈ w → h ≠ 0 → Fresh w h → Reach (w ++ [⟨s.log.take n, h⟩])
  /-- A new store. -/
  | created {w} (h : Nat) : Reach w → h ≠ 0 → Fresh w h → Reach (w ++ [⟨[], h⟩])
  /-- The i-th store commits. -/
  | commit {w} (i : Nat) (s : Store K V) (ws : Writes K V) :
      Reach w → w[i]? = some s → Reach (w.set i ⟨s.log ++ [(s.mark, ws)], s.mark⟩)

/-- Log a has the mark h ≠ 0 at its entry m, and so has b: then they agree through it. -/
def Agree (a b : List (Entry K V)) : Prop :=
  ∀ m x y, a[m]? = some x → b[m]? = some y → x.1 = y.1 → x.1 ≠ 0 → a.take (m + 1) = b.take (m + 1)

/-- Only the store that drew h adds entries under it: every other log has them from its. -/
def Owns (s : Store K V) (b : List (Entry K V)) : Prop :=
  ∀ m y, b[m]? = some y → y.1 = s.mark → s.mark ≠ 0 →
    m < s.log.length ∧ s.log.take (m + 1) = b.take (m + 1)

structure WInv (w : List (Store K V)) : Prop where
  agree : ∀ a ∈ w, ∀ b ∈ w, Agree a.log b.log
  owns : ∀ a ∈ w, ∀ b ∈ w, Owns a b.log
  distinct : ∀ (i j : Nat) (a b : Store K V), w[i]? = some a → w[j]? = some b → a.mark = b.mark → a.mark ≠ 0 → i = j

theorem take_get {α : Type} {l : List α} {n m : Nat} {x : α} (h : (l.take n)[m]? = some x) :
    m < n ∧ l[m]? = some x := by
  rw [List.getElem?_take] at h
  split at h
  · exact ⟨by assumption, h⟩
  · cases h

theorem take_take_lt {α : Type} (l : List α) {n m : Nat} (h : m < n) :
    (l.take n).take (m + 1) = l.take (m + 1) := by
  rw [List.take_take, Nat.min_eq_left (by omega)]

theorem agree_symm {a b : List (Entry K V)} (h : Agree a b) : Agree b a :=
  fun m x y hx hy e hz => (h m y x hy hx e.symm (e ▸ hz)).symm

theorem agree_refl (a : List (Entry K V)) : Agree a a := fun _ _ _ _ _ _ _ => rfl

theorem agree_take {a b : List (Entry K V)} (n : Nat) (h : Agree a b) : Agree (a.take n) b := by
  intro m x y hx hy e hz
  obtain ⟨hm, hx⟩ := take_get hx
  rw [take_take_lt a hm]
  exact h m x y hx hy e hz

/-- Adding a store whose log agrees with every other's and whose mark is new, or 0. -/
theorem winv_add {w : List (Store K V)} (hi : WInv w) (n : Store K V)
    (ha : ∀ b ∈ w, Agree n.log b.log) (ho : ∀ a ∈ w, Owns a n.log)
    (hf : n.mark = 0 ∨ (Fresh w n.mark ∧ ∀ e ∈ n.log, e.1 ≠ n.mark)) : WInv (w ++ [n]) := by
  have own : ∀ b, b ∈ w ∨ b = n → Owns n b.log := by
    intro b hb m y hy e hz
    rcases hf with h0 | ⟨hf, hn⟩
    · exact absurd h0 hz
    · rcases hb with hb | rfl
      · exact absurd e ((hf b hb).2 y (List.mem_of_getElem? hy))
      · exact absurd e (hn y (List.mem_of_getElem? hy))
  refine ⟨?_, ?_, ?_⟩
  · intro a ma b mb
    simp only [List.mem_append, List.mem_singleton] at ma mb
    rcases ma with ma | rfl <;> rcases mb with mb | rfl
    · exact hi.agree a ma b mb
    · exact agree_symm (ha a ma)
    · exact ha b mb
    · exact agree_refl _
  · intro a ma b mb
    simp only [List.mem_append, List.mem_singleton] at ma mb
    rcases ma with ma | rfl
    · rcases mb with mb | rfl
      · exact hi.owns a ma b mb
      · exact ho a ma
    · exact own b mb
  · intro i j a b hia hjb e hz
    rw [List.getElem?_append] at hia hjb
    have last : ∀ (k : Nat) (c : Store K V), ¬ k < w.length →
        ([n] : List (Store K V))[k - w.length]? = some c → k = w.length ∧ c = n := by
      intro k c hk hc
      cases hd : k - w.length with
      | zero =>
        rw [hd] at hc
        simp only [List.getElem?_cons_zero, Option.some.injEq] at hc
        exact ⟨by omega, hc.symm⟩
      | succ d => rw [hd] at hc; simp at hc
    split at hia <;> split at hjb
    · exact hi.distinct i j a b hia hjb e hz
    · next h2 =>
      obtain ⟨_, rfl⟩ := last j b h2 hjb
      rcases hf with h0 | ⟨hf, _⟩
      · exact absurd (e.trans h0) hz
      · exact absurd e (hf a (List.mem_of_getElem? hia)).1
    · next h1 _ =>
      obtain ⟨_, rfl⟩ := last i a h1 hia
      rcases hf with h0 | ⟨hf, _⟩
      · exact absurd h0 hz
      · exact absurd e.symm (hf b (List.mem_of_getElem? hjb)).1
    · next h1 h2 =>
      rw [(last i a h1 hia).1, (last j b h2 hjb).1]

theorem owns_take {s : Store K V} {b : List (Entry K V)} (n : Nat) (h : Owns s b) :
    Owns s (b.take n) := by
  intro m y hy e hz
  obtain ⟨hm, hy⟩ := take_get hy
  rw [take_take_lt b hm]
  exact h m y hy e hz

/-- An entry of a log after an append is an old one, or the new last. -/
theorem append_get {α : Type} {l : List α} {x y : α} {m : Nat} (h : (l ++ [x])[m]? = some y) :
    (m < l.length ∧ l[m]? = some y) ∨ (m = l.length ∧ y = x) := by
  rw [List.getElem?_append] at h
  split at h
  · exact Or.inl ⟨by assumption, h⟩
  · next hm =>
    cases hd : m - l.length with
    | zero =>
      rw [hd] at h
      simp only [List.getElem?_cons_zero, Option.some.injEq] at h
      exact Or.inr ⟨by omega, h.symm⟩
    | succ d => rw [hd] at h; simp at h

theorem take_append_lt {α : Type} (l : List α) (x : α) {m : Nat} (h : m < l.length) :
    (l ++ [x]).take (m + 1) = l.take (m + 1) := List.take_append_of_le_length (by omega)

theorem set_mem {w : List (Store K V)} {i : Nat} {s n b : Store K V} (_ : w[i]? = some s)
    (hb : b ∈ w.set i n) : b = n ∨ ∃ j, j ≠ i ∧ w[j]? = some b := by
  obtain ⟨j, hj⟩ := List.mem_iff_getElem?.mp hb
  rw [List.getElem?_set] at hj
  split at hj
  · split at hj
    · exact Or.inl (Option.some.inj hj).symm
    · cases hj
  · next h => exact Or.inr ⟨j, fun e => h e.symm, hj⟩

theorem winv_commit {w : List (Store K V)} (hi : WInv w) (i : Nat) (s : Store K V)
    (ws : Writes K V) (hs : w[i]? = some s) :
    WInv (w.set i ⟨s.log ++ [(s.mark, ws)], s.mark⟩) := by
  have ms := List.mem_of_getElem? hs
  -- Another log can't have an entry under s's mark that s doesn't have
  have agr : ∀ b ∈ w, Agree (s.log ++ [(s.mark, ws)]) b.log := by
    intro b mb m x y hx hy e hz
    rcases append_get hx with ⟨hm, hx⟩ | ⟨hm, rfl⟩
    · rw [take_append_lt _ _ hm]
      exact hi.agree s ms b mb m x y hx hy e hz
    · have := (hi.owns s ms b mb m y hy e.symm hz).1
      omega
  refine ⟨?_, ?_, ?_⟩
  · intro a ma b mb
    rcases set_mem hs ma with rfl | ⟨ja, _, ha⟩ <;> rcases set_mem hs mb with rfl | ⟨jb, _, hb⟩
    · exact agree_refl _
    · exact agr b (List.mem_of_getElem? hb)
    · exact agree_symm (agr a (List.mem_of_getElem? ha))
    · exact hi.agree a (List.mem_of_getElem? ha) b (List.mem_of_getElem? hb)
  · intro a ma b mb m y hy e hz
    rcases set_mem hs ma with rfl | ⟨ja, na, ha⟩ <;> rcases set_mem hs mb with rfl | ⟨jb, _, hb⟩
    · refine ⟨?_, rfl⟩
      have := (List.getElem?_eq_some_iff.mp hy).1
      exact this
    · obtain ⟨hm, ht⟩ := hi.owns s ms b (List.mem_of_getElem? hb) m y hy e hz
      refine ⟨by simp only [List.length_append]; omega, ?_⟩
      show (s.log ++ [(s.mark, ws)]).take (m + 1) = _
      rw [take_append_lt _ _ hm]
      exact ht
    · rcases append_get hy with ⟨hm, hy⟩ | ⟨_, rfl⟩
      · show _ ∧ _ = (s.log ++ [(s.mark, ws)]).take (m + 1)
        rw [take_append_lt _ _ hm]
        exact hi.owns a (List.mem_of_getElem? ha) s ms m y hy e hz
      · exact absurd (hi.distinct ja i a s ha hs e.symm hz) na
    · exact hi.owns a (List.mem_of_getElem? ha) b (List.mem_of_getElem? hb) m y hy e hz
  · intro j k a b hja hkb e hz
    have back : ∀ (l : Nat) (c : Store K V),
        (w.set i ⟨s.log ++ [(s.mark, ws)], s.mark⟩)[l]? = some c →
          ∃ c', w[l]? = some c' ∧ c'.mark = c.mark := by
      intro l c hc
      rw [List.getElem?_set] at hc
      split at hc
      · next h =>
        split at hc
        · cases hc
          exact ⟨s, h ▸ hs, rfl⟩
        · cases hc
      · exact ⟨c, hc, rfl⟩
    obtain ⟨a', ha, ea⟩ := back j a hja
    obtain ⟨b', hb, eb⟩ := back k b hkb
    exact hi.distinct j k a' b' ha hb (by rw [ea, eb, e]) (by rw [ea]; exact hz)

theorem legacy_zero (log : List (Writes K V)) (m : Nat) (x : Entry K V)
    (h : (log.map ((0, ·)))[m]? = some x) : x.1 = 0 := by
  rw [List.getElem?_map, Option.map_eq_some_iff] at h
  obtain ⟨_, _, rfl⟩ := h
  rfl

theorem reach_inv {w : List (Store K V)} (h : Reach w) : WInv w := by
  induction h with
  | init => exact ⟨by simp, by simp, by simp⟩
  | legacy log _ ih =>
    refine winv_add ih _ ?_ ?_ (Or.inl rfl)
    · intro b _ m x y hx _ _ hz
      exact absurd (legacy_zero log m x hx) hz
    · intro a _ m y hy e hz
      exact absurd (e ▸ legacy_zero log m y hy) hz
  | opened s n h _ hs _ hf ih =>
    refine winv_add ih _ (fun b hb => agree_take n (ih.agree s hs b hb))
      (fun a ha => owns_take n (ih.owns a ha s hs)) (Or.inr ⟨hf, ?_⟩)
    intro e he
    exact (hf s hs).2 e (List.mem_of_mem_take he)
  | created h _ _ hf ih =>
    exact winv_add ih _ (fun _ _ m x y hx _ _ _ => by simp at hx)
      (fun _ _ m y hy _ _ => by simp at hy) (Or.inr ⟨hf, by simp⟩)
  | commit i s ws _ hs ih => exact winv_commit ih i s ws hs

/-- Two stores with the same nonzero mark at version m have the same history up to m. -/
theorem same_history {w : List (Store K V)} (h : Reach w) (a b : Store K V) (ha : a ∈ w)
    (hb : b ∈ w) (m x : Nat) (hx : x ≠ 0) (h1 : markAt a.log m = some x)
    (h2 : markAt b.log m = some x) : a.log.take m = b.log.take m := by
  cases m with
  | zero => rfl
  | succ m =>
    simp only [markAt, Option.map_eq_some_iff] at h1 h2
    obtain ⟨e1, h1, rfl⟩ := h1
    obtain ⟨e2, h2, e⟩ := h2
    exact (reach_inv h).agree a ha b hb m e1 e2 h1 h2 e.symm hx

/-! ### The mirror -/

variable [DecidableEq K]

def writes (log : List (Entry K V)) : List (Writes K V) := log.map (·.2)

/-- The mirror with the mark of the version it holds (`wvlet.oltp.mark`). -/
structure Marked (K V : Type) where
  mirror : Mirror K V
  mark : Nat

def Marked.init : Marked K V := ⟨Mirror.init, 0⟩

/--
A cut of the store with log `log`. `base` is the version and mark that the subscriber read from the
mirror: it goes on only when its store has that mark there, and records `base` in the commit's
`reads`. L-Store then accepts the commit only when the mirror is still at `base`.
-/
def mstep (log : List (Entry K V)) (m : Marked K V) (base : Nat × Nat) (a : Attempt K V) :
    Option (Marked K V) :=
  if base = (m.mirror.cursor, m.mark) ∧ markAt log base.1 = some base.2 then
    match step (writes log) m.mirror a, markAt log a.cut with
    | some m', some h => some ⟨m', h⟩
    | _, _ => none
  else none

/-- A rebuild drops the tables and creates them from a snapshot, whatever they held. -/
def rebuild (log : List (Entry K V)) (t : Nat) (rows : List (K × V)) : Option (Marked K V) :=
  (markAt log t).map fun h => ⟨⟨rows, t⟩, h⟩

/-- A cut from another base than the mirror's is rejected. -/
theorem stale_base (log : List (Entry K V)) (m : Marked K V) (base : Nat × Nat)
    (a : Attempt K V) (h : base ≠ (m.mirror.cursor, m.mark)) : mstep log m base a = none := by
  simp [mstep, h]

/-- The mirror holds the state after the versions `hist`, the last of which is its cursor. -/
structure Holds (hist : List (Entry K V)) (m : Marked K V) : Prop where
  rows : Inv (writes hist) m.mirror
  cursor : m.mirror.cursor = hist.length
  mark : markAt hist hist.length = some m.mark

omit [DecidableEq K] in
theorem markAt_take (log : List (Entry K V)) (t : Nat) (h : t ≤ log.length) :
    markAt (log.take t) (log.take t).length = markAt log t := by
  rw [List.length_take, Nat.min_eq_left h]
  cases t with
  | zero => rfl
  | succ t => simp [markAt]

theorem stateAt_take (log : List (Writes K V)) (t : Nat) (k : K) :
    stateAt (log.take t) t k = stateAt log t k := by simp [stateAt, List.take_take]

theorem holds_of_inv (log : List (Entry K V)) (m : Mirror K V) (h : Nat)
    (hi : Inv (writes log) m) (hm : markAt log m.cursor = some h) :
    Holds (log.take m.cursor) ⟨m, h⟩ := by
  have hl : m.cursor ≤ log.length := by simpa [writes] using hi.committed
  refine ⟨⟨?_, hi.keyed, ?_⟩, ?_, ?_⟩
  · intro k
    show _ = stateAt ((log.take m.cursor).map (·.2)) m.cursor k
    rw [hi.mirror k, List.map_take]
    exact (stateAt_take _ _ k).symm
  · simp [writes, Nat.min_eq_left hl]
  · simp [Nat.min_eq_left hl]
  · rw [markAt_take log m.cursor hl]
    exact hm

/-- A store the mirror may follow without marks: it has the history that the mirror holds. -/
def Agrees (hist : List (Entry K V)) (log : List (Entry K V)) : Prop :=
  log.take hist.length = hist

/--
Every store ever opened, the mirror, and the history that the mirror holds. Any store may attempt a
cut, at any time and from any base it read. Without a mark, nothing shows that a store has the
mirror's history, so there it is assumed.
-/
inductive MReach : List (Store K V) → Marked K V → List (Entry K V) → Prop where
  | init : MReach [] Marked.init []
  | store {w w' m hist} : MReach w m hist → Reach w' → (∀ s ∈ w, ∃ s' ∈ w', s.log <+: s'.log) →
      MReach w' m hist
  | cut {w m m' hist} (s : Store K V) (base : Nat × Nat) (a : Attempt K V) :
      MReach w m hist → s ∈ w → Valid (writes s.log) m.mirror a →
      (m.mark = 0 → Agrees hist s.log) → mstep s.log m base a = some m' →
      MReach w m' (s.log.take a.cut)
  | rebuild {w m m' hist} (s : Store K V) (t : Nat) (rows : List (K × V)) :
      MReach w m hist → s ∈ w → Valid (writes s.log) m.mirror (.reseed t rows) →
      rebuild s.log t rows = some m' → MReach w m' (s.log.take t)

omit [DecidableEq K] in
theorem markAt_prefix {a b : List (Entry K V)} (h : a <+: b) {v x : Nat}
    (hx : markAt a v = some x) : markAt b v = some x := by
  obtain ⟨c, rfl⟩ := h
  cases v with
  | zero => exact hx
  | succ v =>
    simp only [markAt, Option.map_eq_some_iff] at hx ⊢
    obtain ⟨e, he, rfl⟩ := hx
    refine ⟨e, ?_, rfl⟩
    rw [List.getElem?_append_left (List.getElem?_eq_some_iff.mp he).1]
    exact he

omit [DecidableEq K] in
theorem markAt_le {a : List (Entry K V)} {v x : Nat} (h : markAt a v = some x) :
    v ≤ a.length := by
  cases v with
  | zero => omega
  | succ v =>
    simp only [markAt, Option.map_eq_some_iff] at h
    obtain ⟨e, he, _⟩ := h
    have := (List.getElem?_eq_some_iff.mp he).1
    omega

/-- The mirror's rows are the state after its history, which some store has. -/
structure MInv (w : List (Store K V)) (m : Marked K V) (hist : List (Entry K V)) : Prop where
  world : Reach w
  holds : Holds hist m
  origin : hist = [] ∨ ∃ s ∈ w, s.log.take hist.length = hist

theorem follows {w : List (Store K V)} {m : Marked K V} {hist : List (Entry K V)}
    (hi : MInv w m hist) (s : Store K V) (hs : s ∈ w)
    (hm : markAt s.log m.mirror.cursor = some m.mark) (hz : m.mark ≠ 0) : Agrees hist s.log := by
  rcases hi.origin with rfl | ⟨o, ho, e⟩
  · rfl
  · rw [hi.holds.cursor] at hm
    have hl : hist.length ≤ o.log.length := by
      have := congrArg List.length e
      rw [List.length_take] at this
      omega
    have ho' : markAt o.log hist.length = some m.mark := by
      rw [← markAt_take _ _ hl, e]
      exact hi.holds.mark
    exact (same_history hi.world s o hs ho _ _ hz hm ho').trans e

theorem mreach_inv {w : List (Store K V)} {m : Marked K V} {hist : List (Entry K V)}
    (h : MReach w m hist) : MInv w m hist := by
  induction h with
  | init =>
    exact ⟨.init, ⟨⟨fun _ => rfl, List.nodup_nil, Nat.zero_le _⟩, rfl, rfl⟩, Or.inl rfl⟩
  | store _ hw hp ih =>
    refine ⟨hw, ih.holds, ?_⟩
    rcases ih.origin with h | ⟨s, hs, e⟩
    · exact Or.inl h
    · obtain ⟨s', hs', c, hc⟩ := hp s hs
      refine Or.inr ⟨s', hs', ?_⟩
      have hl := congrArg List.length e
      rw [List.length_take] at hl
      rw [← hc, List.take_append_of_le_length (by omega)]
      exact e
  | @cut w m m' hist s base a _ hs hv h0 hstep ih =>
    simp only [mstep] at hstep
    split at hstep
    · next hb =>
      obtain ⟨rfl, hb⟩ := hb
      split at hstep
      · next n h hn hh =>
        cases hstep
        have hag : Agrees hist s.log := by
          by_cases hz : m.mark = 0
          · exact h0 hz
          · exact follows ih s hs hb hz
        have hmi : Inv (writes s.log) m.mirror := by
          have hr := ih.holds.rows
          refine ⟨?_, hr.keyed, by simpa [writes] using markAt_le hb⟩
          intro k
          have e : writes hist = (writes s.log).take m.mirror.cursor := by
            rw [ih.holds.cursor, writes, writes, ← List.map_take, hag]
          rw [hr.mirror k, e, stateAt_take]
        have hni := step_inv _ _ _ a hmi hv hn
        have hc := (step_cursor _ _ _ a hn).2
        refine ⟨ih.world, ?_, Or.inr ⟨s, hs, ?_⟩⟩
        · rw [← hc]
          exact holds_of_inv s.log n h hni (by rw [hc]; exact hh)
        · rw [List.length_take, Nat.min_eq_left (markAt_le hh)]
      · cases hstep
    · cases hstep
  | @rebuild w m m' hist s t rows _ hs hv hr ih =>
    simp only [rebuild, Option.map_eq_some_iff] at hr
    obtain ⟨h, hh, rfl⟩ := hr
    refine ⟨ih.world, holds_of_inv s.log ⟨rows, t⟩ h ⟨hv.2.1, hv.2.2, hv.1⟩ hh, Or.inr ⟨s, hs, ?_⟩⟩
    rw [List.length_take, Nat.min_eq_left (markAt_le hh)]

/--
Whichever copies of a store cut into the mirror, it equals the snapshot at its version of every
store that has its mark there. So a copy whose history split from it before that version, which
has another mark there or none, is the only kind it may differ from, and `mstep` rejects those.
-/
theorem marked_mirror_at_cursor {w : List (Store K V)} {m : Marked K V} {hist : List (Entry K V)}
    (h : MReach w m hist) (s : Store K V) (hs : s ∈ w) (hz : m.mark ≠ 0)
    (hm : markAt s.log m.mirror.cursor = some m.mark) (k : K) :
    look m.mirror.rows k = stateAt (writes s.log) m.mirror.cursor k := by
  have hi := mreach_inv h
  have hag := follows hi s hs hm hz
  rw [hi.holds.rows.mirror k, ← stateAt_take (writes s.log)]
  congr 1
  rw [hi.holds.cursor, writes, writes, ← List.map_take, hag]

/-- A store that has the mirror's mark at its version, and later versions, makes progress. -/
theorem marked_progress (log : List (Entry K V)) (m : Marked K V) (f t : Nat)
    (hm : markAt log m.mirror.cursor = some m.mark) (h : m.mirror.cursor < t)
    (ht : t ≤ log.length) : (mstep log m (m.mirror.cursor, m.mark) (.batch f t)).isSome := by
  have hk : ∃ x, markAt log t = some x := by
    cases t with
    | zero => omega
    | succ t => exact ⟨log[t].1, by simp [markAt, List.getElem?_eq_getElem (show t < log.length by omega)]⟩
  obtain ⟨x, hx⟩ := hk
  simp [mstep, hm, step, Nat.not_le.mpr h, Attempt.cut, hx]

end Wvlet.Oltp.History
