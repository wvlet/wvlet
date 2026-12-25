/-
Licensed under the Apache License, Version 2.0.

Workspaces of the L-Store catalog (plans/2026-12-14-lstore-workspaces.md, phase 1 in
plans/2026-12-15-lstore-workspaces-phase1.md): a workspace holds entries keyed by logical path, each
naming an object by path. Workspaces are independent of each other, so the model is one workspace.

Paths and visibility:
- A path is its `/`-separated segments. `compat p q`: neither path is a folder of the other (nor
  equal to it). A state is well formed (`WF`) when its paths are pairwise `compat`: one entry per
  path, and no path that is also a folder of another entry, as in git.
- `PutFiles` (`put`) replaces or adds entries; it is valid when its paths are pairwise `compat` and
  each is `compat` with every live path it doesn't replace. `DeleteFiles` (`del`) removes the
  entries a selector matches: a path, or every path under a folder. It is valid when each selector
  matches an entry.
- Both lower to the relation operations of `Visibility.lean` (a put is a `del` then a `put` of its
  path), so `ws_read_replay`: the versioned rows read at N equal the state after replaying N batches,
  and `ws_read_wf`: a valid log reads a well-formed state at every version.

`NoPathChangeSince(base, selectors)`:
- `npcs`: no operation after the base put or deleted a path a selector matches.
- `npcs_stable`: when it holds, every matched path has the same entries at the head as at the base,
  so a writer that read those paths at the base reads the same at the head.
- `npcs_exclusive`: a transaction that puts or deletes a path another transaction's condition
  matches makes that condition fail once it commits after the base, so of two writers from one base
  that write a path the other names, the later one is rejected.

Two-phase deletion with reuse by reference (`Hist`): one object's history, with every commit that
adds an entry naming it (`Ref`), a mark pass, and a sweep pass. Each commit read the object at some
time `s`: its own upload (`src = none`), or when a version retained then, however old, named it by
an earlier entry (`src = some j`, the condition `ReusesObjects`). A commit lands within the grace
period of `s` (validation checks `ReusesObjects`' source time; staged uploads already have this
rule). A pack object is an object: an entry names its pack whatever its offset, so the same history
keeps it.
- What the mark pass guarantees (`markOk`): an object an entry committed by the mark names at a
  later version, or at a version retained at the mark, is not marked. It holds when the pass reads
  every branch's head at the mark and every retained version: a linear log's head names every entry
  committed by then that a later version of that branch names, and a branch forked after the mark
  forks from a retained version. These are hypotheses here; the expiry code's traces check them.
- Retention is monotone (`mono`): a version retained at a time and committed by an earlier one was
  retained at the earlier one, since floors only rise.
- The sweep waits a grace period after the mark and sees no commit naming the object since the mark.
- `swept_unnamed`: no version retained at the sweep, and no version after the mark (so no later
  commit, on any branch), names the swept object. `refs_before_mark`: every commit naming it landed
  by the mark. `grace_needed`: with every rule but the grace rule, a writer that read the object at a version
  the mark no longer retains names it after the sweep. Each (mark, sweep) pair is checked on its own, so concurrent passes stay safe.
-/
import WvletFormal.LogCatalog.Visibility

namespace Wvlet.LogCatalog.Workspace

open Wvlet.LogCatalog

/-- A logical path: its `/`-separated segments. -/
abbrev Path := List String

/-- Neither path is a folder of the other, nor equal to it. -/
def compat (p q : Path) : Bool := !(p.isPrefixOf q || q.isPrefixOf p)

/-- A selector of `DeleteFiles` and `NoPathChangeSince`: a path, or every path under a folder. -/
inductive Sel where
  | path (p : Path)
  | under (p : Path)
  deriving Repr, DecidableEq

def Sel.matches : Sel → Path → Bool
  | .path p, q => p == q
  | .under p, q => p.isPrefixOf q && p != q

/-- A workspace operation, with entries of type `E`. -/
inductive WOp (E : Type) where
  | put (es : List (Path × E))
  | del (sels : List Sel)

variable {E : Type}

def paths (s : Snap Path E) : List Path := s.map (·.1)

/-- One entry per path, and no path that is a folder of another. -/
def WF (s : Snap Path E) : Prop := (paths s).Pairwise fun p q => compat p q = true

def matchedBy (sels : List Sel) (p : Path) : Bool := sels.any fun sel => sel.matches p

/-- A put of one entry: remove the path's entry, then add the new one. -/
def lowerPut (e : Path × E) : Batch Path E := [.del e.1, .put e.1 e.2]

/-- The relation operations of one workspace operation at state `s`. -/
def lowerW (s : Snap Path E) : WOp E → Batch Path E
  | .put es => es.flatMap lowerPut
  | .del sels => (s.filter fun x => matchedBy sels x.1).map fun x => .del x.1

def applyW (s : Snap Path E) (op : WOp E) : Snap Path E := applyBatchS s (lowerW s op)

def valid (s : Snap Path E) : WOp E → Bool
  | .put es =>
    ((es.map (·.1)).Pairwise fun p q => compat p q = true) &&
      es.all fun e => s.all fun x => x.1 == e.1 || compat x.1 e.1
  | .del sels => sels.all fun sel => s.any fun x => sel.matches x.1

/-- Operations applied in order (a transaction, a batch, or the batches after a base). -/
def applyWs (s : Snap Path E) (ops : List (WOp E)) : Snap Path E := ops.foldl applyW s

/-- The relation operations of operations applied in order from `s`. -/
def lowerB : Snap Path E → List (WOp E) → Batch Path E
  | _, [] => []
  | s, op :: ops => lowerW s op ++ lowerB (applyW s op) ops

/-- Every operation is valid against the state its predecessors left. -/
def validWs : Snap Path E → List (WOp E) → Bool
  | _, [] => true
  | s, op :: ops => valid s op && validWs (applyW s op) ops

/-! ### Well-formed states -/

def opKey {K V : Type} : RelOp K V → K
  | .put k _ => k
  | .del k => k
  | .upd k _ => k

theorem isPrefixOf_refl (p : Path) : p.isPrefixOf p = true :=
  List.isPrefixOf_iff_prefix.mpr (List.prefix_refl _)

theorem compat_ne {p q : Path} (h : compat p q = true) : p ≠ q := by
  intro hpq
  subst hpq
  simp [compat, isPrefixOf_refl] at h

theorem paths_filter (s : Snap Path E) (f : Path × E → Bool) :
    (paths (s.filter f)).Sublist (paths s) :=
  List.Sublist.map _ List.filter_sublist

theorem wf_filter {s : Snap Path E} (f : Path × E → Bool) (h : WF s) : WF (s.filter f) :=
  List.Pairwise.sublist (paths_filter s f) h

/-- Removing a path's entry and adding one keeps a state well formed when the path is `compat` with
every other live path. -/
theorem wf_upsert {s : Snap Path E} (p : Path) (v : E) (h : WF s)
    (hc : ∀ x ∈ s, x.1 = p ∨ compat x.1 p = true) :
    WF (applyS (applyS s (.del p)) (.put p v)) := by
  simp only [applyS, WF, paths, List.map_append, List.map_cons, List.map_nil]
  apply List.pairwise_append.mpr
  refine ⟨wf_filter _ h, List.pairwise_singleton _ _, ?_⟩
  intro a ha b hb
  simp only [List.mem_singleton] at hb
  subst hb
  obtain ⟨x, hx, rfl⟩ := List.mem_map.mp ha
  have hx' := List.mem_filter.mp hx
  rcases hc x hx'.1 with he | he
  · simp [he] at hx'
  · exact he

theorem wf_puts (es : List (Path × E)) :
    ∀ (s : Snap Path E), WF s →
      ((es.map (·.1)).Pairwise fun p q => compat p q = true) →
      (∀ e ∈ es, ∀ x ∈ s, x.1 = e.1 ∨ compat x.1 e.1 = true) →
      WF (applyBatchS s (es.flatMap lowerPut)) := by
  induction es with
  | nil => intro s h _ _; exact h
  | cons e es ih =>
    intro s h hp hc
    rw [List.flatMap_cons, applyBatchS_append]
    have h1 : applyBatchS s (lowerPut e) = applyS (applyS s (.del e.1)) (.put e.1 e.2) := rfl
    rw [h1]
    simp only [List.map_cons, List.pairwise_cons] at hp
    apply ih
    · exact wf_upsert e.1 e.2 h (hc e List.mem_cons_self)
    · exact hp.2
    · intro e' he' x hx
      simp only [applyS, List.mem_append, List.mem_filter, List.mem_singleton] at hx
      rcases hx with ⟨hx, _⟩ | rfl
      · exact hc e' (List.mem_cons_of_mem _ he') x hx
      · exact Or.inr (hp.1 e'.1 (List.mem_map_of_mem he'))

theorem wf_dels (ks : List Path) :
    ∀ (s : Snap Path E), WF s → WF (applyBatchS s (ks.map fun k => RelOp.del k)) := by
  induction ks with
  | nil => intro s h; exact h
  | cons k ks ih =>
    intro s h
    simp only [List.map_cons, applyBatchS, List.foldl_cons] at *
    exact ih _ (wf_filter _ h)

/-- A valid operation keeps a state well formed. -/
theorem wf_applyW (s : Snap Path E) (op : WOp E) (h : WF s) (hv : valid s op = true) :
    WF (applyW s op) := by
  cases op with
  | put es =>
    simp only [valid, Bool.and_eq_true, List.all_eq_true, Bool.or_eq_true, beq_iff_eq,
      decide_eq_true_eq] at hv
    exact wf_puts es s h hv.1 hv.2
  | del sels =>
    simp only [applyW, lowerW]
    have := wf_dels ((s.filter fun x => matchedBy sels x.1).map (·.1)) s h
    simpa [List.map_map, Function.comp_def] using this

theorem wf_applyWs (ops : List (WOp E)) :
    ∀ (s : Snap Path E), WF s → validWs s ops = true → WF (applyWs s ops) := by
  induction ops with
  | nil => intro s h _; exact h
  | cons op ops ih =>
    intro s h hv
    simp only [validWs, Bool.and_eq_true] at hv
    exact ih _ (wf_applyW s op h hv.1) hv.2

/-! ### Visibility -/

theorem applyBatchS_lowerB (ops : List (WOp E)) :
    ∀ (s : Snap Path E), applyBatchS s (lowerB s ops) = applyWs s ops := by
  induction ops with
  | nil => intro s; rfl
  | cons op ops ih =>
    intro s
    simp only [lowerB, applyBatchS_append, applyWs, List.foldl_cons]
    exact ih (applyW s op)

/-- The relation batches of a log of workspace batches, from state `s`. -/
def lowerLog : Snap Path E → List (List (WOp E)) → List (Batch Path E)
  | _, [] => []
  | s, b :: bs => lowerB s b :: lowerLog (applyWs s b) bs

/-- Replay of workspace batches. -/
def replayW (s : Snap Path E) (log : List (List (WOp E))) : Snap Path E := log.foldl applyWs s

/-- Every batch of the log is valid. -/
def validLog : Snap Path E → List (List (WOp E)) → Bool
  | _, [] => true
  | s, b :: bs => validWs s b && validLog (applyWs s b) bs

theorem replayS_lowerLog (log : List (List (WOp E))) :
    ∀ (s : Snap Path E), replayS s (lowerLog s log) = replayW s log := by
  induction log with
  | nil => intro s; rfl
  | cons b bs ih =>
    intro s
    simp only [lowerLog, replayS, replayW, List.foldl_cons] at *
    rw [show applyBatchS s (lowerB s b) = applyWs s b from applyBatchS_lowerB b s]
    exact ih _

theorem lowerLog_take (log : List (List (WOp E))) :
    ∀ (s : Snap Path E) (N : Nat), (lowerLog s log).take N = lowerLog s (log.take N) := by
  induction log with
  | nil => intro s N; simp [lowerLog]
  | cons b bs ih =>
    intro s N
    cases N with
    | zero => simp [lowerLog]
    | succ N => simp [lowerLog, ih]

/-- The versioned rows of a workspace's log, read at N, equal the state after N batches. -/
theorem ws_read_replay (log : List (List (WOp E))) (N : Nat) :
    read (replayV (lowerLog [] log)) N = replayW [] (log.take N) := by
  rw [read_replay, lowerLog_take, replayS_lowerLog]

theorem wf_replayW (log : List (List (WOp E))) :
    ∀ (s : Snap Path E), WF s → validLog s log = true → WF (replayW s log) := by
  induction log with
  | nil => intro s h _; exact h
  | cons b bs ih =>
    intro s h hv
    simp only [validLog, Bool.and_eq_true] at hv
    exact ih _ (wf_applyWs b s h hv.1) hv.2

theorem validLog_take (log : List (List (WOp E))) :
    ∀ (s : Snap Path E) (N : Nat), validLog s log = true → validLog s (log.take N) = true := by
  induction log with
  | nil => intro s N _; simp [validLog]
  | cons b bs ih =>
    intro s N h
    cases N with
    | zero => simp [validLog]
    | succ N =>
      simp only [validLog, Bool.and_eq_true, List.take_succ_cons] at *
      exact ⟨h.1, ih _ N h.2⟩

/-- A valid log reads a well-formed state at every version: at most one entry per path, and no path
that is a folder of another. -/
theorem ws_read_wf (log : List (List (WOp E))) (N : Nat) (hv : validLog [] log = true) :
    WF (read (replayV (lowerLog [] log)) N) := by
  rw [ws_read_replay]
  exact wf_replayW _ [] (List.Pairwise.nil) (validLog_take log [] N hv)

/-! ### `NoPathChangeSince` -/

/-- The paths the operations put or deleted, applied in order from `s`. -/
def changed (s : Snap Path E) (ops : List (WOp E)) : List Path := (lowerB s ops).map opKey

/-- `NoPathChangeSince`: no operation after the base state `s` changed a path a selector matches. -/
def npcs (s : Snap Path E) (ops : List (WOp E)) (sels : List Sel) : Bool :=
  (changed s ops).all fun p => !matchedBy sels p

section
variable {K : Type} [DecidableEq K]

/-- The entries at path `p`. -/
def at_ (s : Snap K E) (p : K) : Snap K E := s.filter fun x => x.1 == p

theorem filter_at (s : Snap K E) (p k : K) (h : k ≠ p) :
    (s.filter fun x => x.1 != k).filter (fun x => x.1 == p) = s.filter fun x => x.1 == p := by
  rw [List.filter_filter]
  apply List.filter_congr
  intro x _
  by_cases hx : x.1 = p
  · simp [hx, Ne.symm h]
  · simp [hx]

theorem at_applyS (s : Snap K E) (p : K) (op : RelOp K E) (h : opKey op ≠ p) :
    at_ (applyS s op) p = at_ s p := by
  cases op with
  | put k v =>
    simp only [opKey] at h
    simp [at_, applyS, List.filter_append, h]
  | del k =>
    simp only [opKey] at h
    exact filter_at s p k h
  | upd k v =>
    simp only [opKey] at h
    simp only [at_, applyS]
    split
    · rw [List.filter_append, filter_at s p k h]
      simp [h]
    · rfl

theorem at_applyBatchS (b : Batch K E) (p : K) :
    ∀ (s : Snap K E), (∀ op ∈ b, opKey op ≠ p) → at_ (applyBatchS s b) p = at_ s p := by
  induction b with
  | nil => intro s _; rfl
  | cons op b ih =>
    intro s h
    simp only [applyBatchS, List.foldl_cons] at *
    rw [ih _ (fun o ho => h o (List.mem_cons_of_mem _ ho))]
    exact at_applyS s p op (h op List.mem_cons_self)

end

/-- When `NoPathChangeSince` holds, every path it matches has the same entries as at the base. -/
theorem npcs_stable (s : Snap Path E) (ops : List (WOp E)) (sels : List Sel)
    (h : npcs s ops sels = true) (p : Path) (hp : matchedBy sels p = true) :
    at_ (applyWs s ops) p = at_ s p := by
  rw [← applyBatchS_lowerB]
  apply at_applyBatchS
  intro op hop heq
  simp only [npcs, changed, List.all_eq_true, List.mem_map, Bool.not_eq_true'] at h
  have := h p ⟨op, hop, heq⟩
  rw [hp] at this
  exact Bool.noConfusion this

theorem lowerB_append (a b : List (WOp E)) :
    ∀ (s : Snap Path E), lowerB s (a ++ b) = lowerB s a ++ lowerB (applyWs s a) b := by
  induction a with
  | nil => intro s; rfl
  | cons op a ih =>
    intro s
    simp only [List.cons_append, lowerB, ih, List.append_assoc, applyWs, List.foldl_cons]

theorem put_changed (ops : List (WOp E)) (es : List (Path × E)) (hop : WOp.put es ∈ ops)
    (e : Path × E) (he : e ∈ es) : ∀ (s : Snap Path E), e.1 ∈ changed s ops := by
  induction ops with
  | nil => simp at hop
  | cons op ops ih =>
    intro s
    simp only [changed, lowerB, List.map_append, List.mem_append] at *
    rcases List.mem_cons.mp hop with rfl | h
    · left
      simp only [lowerW, List.map_flatMap, List.mem_flatMap]
      exact ⟨e, he, by simp [lowerPut, opKey]⟩
    · right
      exact ih h _

/-- A transaction `t1` committed after the base that changed a path the condition matches (put it,
or deleted its entry) makes the condition of a later transaction fail. -/
theorem npcs_exclusive (s : Snap Path E) (pre t1 post : List (WOp E)) (sels : List Sel) (p : Path)
    (hc : p ∈ changed (applyWs s pre) t1) (hm : matchedBy sels p = true) :
    npcs s (pre ++ t1 ++ post) sels = false := by
  have hc' : p ∈ changed s (pre ++ t1 ++ post) := by
    simp only [changed, lowerB_append, List.map_append, List.mem_append] at hc ⊢
    exact Or.inl (Or.inr hc)
  simp only [npcs]
  apply Bool.eq_false_iff.mpr
  intro hall
  have := List.all_eq_true.mp hall p hc'
  rw [hm] at this
  exact Bool.noConfusion this

/-- So of two transactions from one base, the later fails when the earlier puts a path its
condition matches. -/
theorem npcs_exclusive_put (s : Snap Path E) (pre t1 post : List (WOp E)) (sels : List Sel)
    (es : List (Path × E)) (hop : WOp.put es ∈ t1) (e : Path × E) (he : e ∈ es)
    (hm : matchedBy sels e.1 = true) : npcs s (pre ++ t1 ++ post) sels = false :=
  npcs_exclusive s pre t1 post sels e.1 (put_changed t1 es hop e he _) hm

/-- A `DeleteFiles` deletes every live entry a selector matches, so each counts as changed. -/
theorem del_changed (s : Snap Path E) (sels : List Sel) (x : Path × E) (hx : x ∈ s)
    (hd : matchedBy sels x.1 = true) : x.1 ∈ changed s [WOp.del sels] := by
  simp only [changed, lowerB, lowerW, List.append_nil, List.map_map, List.mem_map,
    List.mem_filter]
  exact ⟨x, ⟨hx, hd⟩, rfl⟩

/-! ### Two-phase deletion with reuse by reference -/

/-- A commit that adds an entry naming the object. -/
structure Ref where
  /-- The commit's batch time. -/
  t : Nat
  /-- The time at which the writer read the object: its upload, or a read of a retained version
  that names it. -/
  s : Nat
  /-- `none`: the transaction uploaded the object; `some j`: it reused the object that entry `j`
  names at a version retained at time `s` (`ReusesObjects`). -/
  src : Option Nat

/-- One object's history as a mark and a sweep see it. -/
structure Hist where
  grace : Nat
  mark : Nat
  sweep : Nat
  refs : List Ref
  /-- `named i x`: a version with batch time `x`, on some branch, names the object by entry `i`. -/
  named : Nat → Nat → Prop
  /-- `ret t x`: at time `t`, the version with batch time `x` is retained. -/
  ret : Nat → Nat → Prop

/-- The rules of a history whose object the sweep deletes. -/
structure Hist.Ok (h : Hist) : Prop where
  /-- `named` speaks only of the entries of commits. -/
  named_ref : ∀ i x, h.named i x → i < h.refs.length
  /-- A commit's own version names its entry. -/
  self : ∀ i r, h.refs[i]? = some r → h.named i r.t
  /-- Validation: a commit lands within the grace period of the version it read the object at. -/
  grace_ok : ∀ r ∈ h.refs, r.s ≤ r.t ∧ r.t ≤ r.s + h.grace
  /-- Object paths are unique, so the object was uploaded once, before the mark that found it. -/
  fresh : ∀ r ∈ h.refs, r.src = none → r.s ≤ h.mark
  /-- The source of a reuse is an earlier entry that names the object at a version retained when
  the writer read it. -/
  src_ok : ∀ i r j, h.refs[i]? = some r → r.src = some j →
    j < i ∧ ∃ x, x ≤ r.s ∧ h.named j x ∧ h.ret r.s x
  /-- The mark pass's contract: it marks no object that an entry committed by the mark names at a
  later version, or at a version retained at the mark. -/
  mark_ok : ∀ i r x, h.refs[i]? = some r → h.named i x → r.t ≤ h.mark →
    h.mark < x ∨ (x ≤ h.mark ∧ h.ret h.mark x) → False
  /-- Retention is monotone. -/
  mono : ∀ t t' x, t ≤ t' → h.ret t' x → x ≤ t → h.ret t x
  /-- The sweep waits a grace period after the mark. -/
  wait : h.mark + h.grace ≤ h.sweep
  /-- The sweep sees no commit naming the object since the mark. -/
  sweep_ok : ∀ r ∈ h.refs, ¬ (h.mark < r.t ∧ r.t ≤ h.sweep)

/-- No version retained at the mark or later, the sweep included, and no version after the mark names
a swept object. -/
theorem swept_unnamed (h : Hist) (ok : h.Ok) :
    ∀ i x, h.named i x → (∃ t, h.mark ≤ t ∧ h.ret t x) ∨ h.mark < x → False := by
  intro i
  induction i using Nat.strongRecOn with
  | ind i ih =>
    intro x hn hx
    cases hr : h.refs[i]? with
    | none =>
      have := ok.named_ref i x hn
      simp [List.getElem?_eq_getElem this] at hr
    | some r =>
      have hmem : r ∈ h.refs := List.mem_of_getElem? hr
      by_cases h1 : r.t ≤ h.mark
      · apply ok.mark_ok i r x hr hn h1
        rcases hx with ⟨t, ht, hw⟩ | hm
        · by_cases hle : x ≤ h.mark
          · exact Or.inr ⟨hle, ok.mono h.mark t x ht hw hle⟩
          · exact Or.inl (Nat.lt_of_not_le hle)
        · exact Or.inl hm
      · by_cases h2 : r.t ≤ h.sweep
        · exact ok.sweep_ok r hmem ⟨Nat.lt_of_not_le h1, h2⟩
        · have hg := ok.grace_ok r hmem
          have hw := ok.wait
          have hs : h.mark < r.s := by omega
          cases hsrc : r.src with
          | none =>
            have := ok.fresh r hmem hsrc
            omega
          | some j =>
            obtain ⟨hj, y, _, hnj, hret⟩ := ok.src_ok i r j hr hsrc
            exact ih j hj y hnj (Or.inl ⟨r.s, Nat.le_of_lt hs, hret⟩)

/-- Every commit that names a swept object landed by the mark. -/
theorem refs_before_mark (h : Hist) (ok : h.Ok) : ∀ r ∈ h.refs, r.t ≤ h.mark := by
  intro r hr
  obtain ⟨i, hi, rfl⟩ := List.getElem_of_mem hr
  by_cases hle : h.refs[i].t ≤ h.mark
  · exact hle
  · exact (swept_unnamed h ok i _ (ok.self i _ (List.getElem?_eq_getElem hi))
      (Or.inr (Nat.lt_of_not_le hle))).elim

/-- The grace rule is needed. Entry 0, committed at 5, is named up to version 9, which the mark no
longer retains. A writer that read the object at 9 and commits at 20 satisfies every rule but the
grace rule (20 ≤ 9 + grace), and names the swept object after the mark. -/
def graceCounter : Hist :=
  { grace := 1, mark := 10, sweep := 11, refs := [⟨5, 5, none⟩, ⟨20, 9, some 0⟩],
    named := fun i x => (i = 0 ∧ 5 ≤ x ∧ x ≤ 9) ∨ (i = 1 ∧ x = 20),
    ret := fun t x => t ≤ x }

theorem grace_needed :
    let h := graceCounter
    (∀ i x, h.named i x → i < h.refs.length) ∧
      (∀ i r, h.refs[i]? = some r → h.named i r.t) ∧
      (∀ r ∈ h.refs, r.src = none → r.s ≤ h.mark) ∧
      (∀ i r j, h.refs[i]? = some r → r.src = some j →
        j < i ∧ ∃ x, x ≤ r.s ∧ h.named j x ∧ h.ret r.s x) ∧
      (∀ i r x, h.refs[i]? = some r → h.named i x → r.t ≤ h.mark →
        h.mark < x ∨ (x ≤ h.mark ∧ h.ret h.mark x) → False) ∧
      (∀ t t' x, t ≤ t' → h.ret t' x → x ≤ t → h.ret t x) ∧
      h.mark + h.grace ≤ h.sweep ∧
      (∀ r ∈ h.refs, ¬ (h.mark < r.t ∧ r.t ≤ h.sweep)) ∧
      h.named 1 20 ∧ h.mark < 20 ∧ ¬ h.Ok := by
  simp only [graceCounter]
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, by decide, ?_, by simp, by decide, ?_⟩
  · intro i x hn
    simp only [List.length_cons, List.length_nil]
    omega
  · intro i r hr
    rcases i with _ | _ | i <;> simp at hr <;> subst hr <;> simp
  · intro r hr hs
    simp only [List.mem_cons, List.not_mem_nil, or_false] at hr
    rcases hr with rfl | rfl <;> simp_all
  · intro i r j hr hj
    rcases i with _ | _ | i <;> simp at hr <;> subst hr <;> simp at hj
    subst hj
    exact ⟨by decide, 9, by decide, by simp, Nat.le_refl 9⟩
  · intro i r x hr hn ht hx
    rcases i with _ | _ | i <;> simp at hr <;> subst hr <;> simp only at hn ht hx <;> omega
  · intro t t' x htt hr hx
    exact Nat.le_trans htt hr
  · intro r hr
    simp only [List.mem_cons, List.not_mem_nil, or_false] at hr
    rcases hr with rfl | rfl <;> simp
  · intro ok
    have := (ok.grace_ok ⟨20, 9, some 0⟩ (by simp)).2
    simp at this

end Wvlet.LogCatalog.Workspace
