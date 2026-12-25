/-
Licensed under the Apache License, Version 2.0.

Recovery epochs of the OLTP engine's log tier (plans/2026-12-12-oltp-engine.md, "Durability" and
"Recovery").

Log nodes are numbered. Each writer (sequencer plus log writer) has an epoch, taken by CAS
(`start`), and its own log `wlog e`. Epoch 0 is the first writer and starts with the empty log.
A later epoch e first seals nodes (`seal`): a node promises to reject every append of an epoch
below e and replies its epoch and log. Once a quorum replied, the writer starts from the most up
to date reply, highest epoch first, then longest (`recover`); that log is its `base`. Then it
appends entries (`append`) and sends its log, from its base up to any length, to nodes
(`deliver`). A node takes it when it has promised no later epoch and it is newer than its own: a
later epoch, or a longer log of the same epoch. A prefix of the writer's log is acknowledged once
a quorum took logs that hold it (`ack`). Every step may happen in any order, at any time, and
messages may arrive late, out of order, or never.

The ghost fields record what the proofs need: `acc`, every log a node took; `replies`, the seal
replies of each epoch; `acked`, every acknowledged prefix.

- `acked_in_later`: a prefix acknowledged in epoch e is a prefix of the log of every later epoch
  that has recovered: no acknowledged commit is lost.
- `sealed_rejects`: a node sealed by epoch x takes no log of an earlier epoch. With
  `acked_in_later`, a fenced writer can acknowledge only what the new epoch already holds.
- Quorums are any system whose quorums intersect (`Quorums`); `majority n` is one, for n nodes.
-/

namespace Wvlet.Oltp.Epoch

/-- A quorum system: any two quorums share a node. -/
structure Quorums where
  isQ : List Nat → Bool
  inter : ∀ a b, isQ a = true → isQ b = true → ∃ i, i ∈ a ∧ i ∈ b

theorem countP_overlap (L : List Nat) (pa pb : Nat → Bool)
    (h : L.length < L.countP pa + L.countP pb) : ∃ i ∈ L, pa i = true ∧ pb i = true := by
  induction L with
  | nil => simp at h
  | cons x L ih =>
    by_cases hx : pa x = true ∧ pb x = true
    · exact ⟨x, by simp, hx⟩
    · have : L.length < L.countP pa + L.countP pb := by
        simp only [List.length_cons, List.countP_cons] at h
        by_cases ha : pa x = true <;> by_cases hb : pb x = true <;> simp_all <;> omega
      obtain ⟨i, hi, hab⟩ := ih this
      exact ⟨i, by simp [hi], hab⟩

/-- More than half of the nodes 0..n-1. -/
def majorityQ (n : Nat) (m : List Nat) : Bool :=
  decide (n < 2 * (List.range n).countP fun i => m.contains i)

def majority (n : Nat) : Quorums where
  isQ := majorityQ n
  inter := by
    intro a b ha hb
    simp only [majorityQ, decide_eq_true_eq] at ha hb
    have : (List.range n).length <
        (List.range n).countP (fun i => a.contains i) + (List.range n).countP (fun i => b.contains i) := by
      simp only [List.length_range]; omega
    obtain ⟨i, _, hai, hbi⟩ := countP_overlap _ _ _ this
    exact ⟨i, by simpa using hai, by simpa using hbi⟩

structure Node where
  /-- No append of an epoch below this one is taken. -/
  promised : Nat
  epoch : Nat
  log : List Nat
  /-- Ghost: every (epoch, log) the node took. -/
  acc : List (Nat × List Nat)
  deriving Repr

/-- A node's answer to a seal: its epoch and log at that moment. -/
structure Reply where
  node : Nat
  epoch : Nat
  log : List Nat
  deriving Repr

structure Sys where
  /-- The next epoch the CAS hands out. -/
  next : Nat
  node : Nat → Node
  /-- The log of each epoch's writer, once it has one. -/
  wlog : Nat → Option (List Nat)
  /-- The log each epoch recovered with. -/
  base : Nat → List Nat
  /-- Ghost: the seal replies of each epoch. -/
  replies : Nat → List Reply
  /-- Ghost: the acknowledged (epoch, prefix) pairs. -/
  acked : List (Nat × List Nat)

def init : Sys where
  next := 1
  node := fun _ => ⟨0, 0, [], []⟩
  wlog := fun e => if e = 0 then some [] else none
  base := fun _ => []
  replies := fun _ => []
  acked := []

inductive Action where
  | start (e : Nat)
  | sealNode (e i : Nat)
  | recover (e : Nat) (m : List Nat)
  | append (e : Nat) (xs : List Nat)
  | deliver (e i n : Nat)
  | ack (e n : Nat) (m : List Nat)
  deriving Repr

def upd {α : Type} (f : Nat → α) (i : Nat) (a : α) : Nat → α := fun j => if j = i then a else f j

/-- r is at least as up to date as r': a later epoch, or the same epoch and no shorter. -/
def better (r r' : Reply) : Bool :=
  decide (r'.epoch < r.epoch) || (decide (r'.epoch = r.epoch) && decide (r'.log.length ≤ r.log.length))

/-- The most up to date reply. -/
def best : List Reply → Option Reply
  | [] => none
  | r :: rs =>
    match best rs with
    | none => some r
    | some b => if better r b then some r else some b

def step (q : Quorums) (s : Sys) : Action → Option Sys
  | .start e => if e = s.next then some { s with next := s.next + 1 } else none
  | .sealNode e i =>
    if e < s.next ∧ (s.wlog e).isNone ∧ (s.node i).promised ≤ e then
      some { s with
        node := upd s.node i { s.node i with promised := e }
        replies := upd s.replies e (s.replies e ++ [⟨i, (s.node i).epoch, (s.node i).log⟩]) }
    else none
  | .recover e m =>
    if (s.wlog e).isNone ∧ q.isQ m ∧ m.all (fun i => (s.replies e).any (·.node == i)) then
      match best ((s.replies e).filter fun r => m.contains r.node) with
      | some rb => some { s with wlog := upd s.wlog e (some rb.log), base := upd s.base e rb.log }
      | none => none
    else none
  | .append e xs =>
    match s.wlog e with
    | some L => some { s with wlog := upd s.wlog e (some (L ++ xs)) }
    | none => none
  | .deliver e i n =>
    match s.wlog e with
    | some L =>
      if (s.base e).length ≤ n ∧ n ≤ L.length ∧ (s.node i).promised ≤ e ∧
          ((s.node i).epoch < e ∨ (s.node i).log.length < n) then
        some { s with node := upd s.node i ⟨e, e, L.take n, (s.node i).acc ++ [(e, L.take n)]⟩ }
      else none
    | none => none
  | .ack e n m =>
    match s.wlog e with
    | some L =>
      if q.isQ m ∧ n ≤ L.length ∧
          m.all (fun i => (s.node i).acc.any fun a => a.1 == e && decide (n ≤ a.2.length)) then
        some { s with acked := s.acked ++ [(e, L.take n)] }
      else none
    | none => none

/-- Apply actions in order; one that doesn't apply changes nothing. -/
def run (q : Quorums) (s : Sys) (acts : List Action) : Sys :=
  acts.foldl (fun s a => (step q s a).getD s) s

/-! ### The invariant -/

/-- l lies between the base and the current log of epoch x's writer. -/
def Fits (s : Sys) (x : Nat) (l : List Nat) : Prop :=
  ∃ L, s.wlog x = some L ∧ s.base x <+: l ∧ l <+: L

/-- (ep, l) is at least as recent as (x, l0). -/
def Dom (x : Nat) (l0 : List Nat) (ep : Nat) (l : List Nat) : Prop :=
  x < ep ∨ (x = ep ∧ l0 <+: l)

/-- rb is at least as up to date as r. -/
def Up (r rb : Reply) : Prop :=
  r.epoch < rb.epoch ∨ (r.epoch = rb.epoch ∧ r.log.length ≤ rb.log.length)

structure Inv (q : Quorums) (s : Sys) : Prop where
  writer : ∀ x L, s.wlog x = some L → s.base x <+: L
  nodeFits : ∀ i, Fits s (s.node i).epoch (s.node i).log
  nodeProm : ∀ i, (s.node i).epoch ≤ (s.node i).promised
  accFits : ∀ i x l0, (x, l0) ∈ (s.node i).acc → Fits s x l0
  accDom : ∀ i x l0, (x, l0) ∈ (s.node i).acc → Dom x l0 (s.node i).epoch (s.node i).log
  replyFits : ∀ e r, r ∈ s.replies e →
    Fits s r.epoch r.log ∧ r.epoch < e ∧ e ≤ (s.node r.node).promised
  replyDom : ∀ e r, r ∈ s.replies e → ∀ x l0, (x, l0) ∈ (s.node r.node).acc → x < e →
    Dom x l0 r.epoch r.log
  recovered : ∀ x L, 0 < x → s.wlog x = some L → ∃ m rb, q.isQ m = true ∧ rb ∈ s.replies x ∧
    rb.log = s.base x ∧ (∀ i ∈ m, ∃ r ∈ s.replies x, r.node = i) ∧
    (∀ r ∈ s.replies x, r.node ∈ m → Up r rb)
  acked : ∀ e p, (e, p) ∈ s.acked →
    ∃ m, q.isQ m = true ∧ ∀ i ∈ m, ∃ l0, (e, l0) ∈ (s.node i).acc ∧ p <+: l0

/-! ### Lemmas -/

theorem upd_same {α : Type} (f : Nat → α) (i : Nat) (a : α) : upd f i a i = a := by simp [upd]

theorem upd_other {α : Type} (f : Nat → α) (i j : Nat) (a : α) (h : j ≠ i) : upd f i a j = f j := by
  simp [upd, h]

theorem prefix_take_of_prefix {a L : List Nat} (n : Nat) (h : a <+: L) (hn : a.length ≤ n) :
    a <+: L.take n :=
  List.prefix_of_prefix_length_le h (List.take_prefix n L)
    (by simp only [List.length_take]; have := h.length_le; omega)

theorem take_prefix_of_prefix {l0 L : List Nat} (n : Nat) (h : l0 <+: L) (hn : n ≤ l0.length) :
    L.take n <+: l0 := by
  have : L.take n = l0.take n := by
    rw [List.prefix_iff_eq_take.1 h, List.take_take, Nat.min_eq_left hn]
  rw [this]
  exact List.take_prefix n l0

theorem fits_wlog {s : Sys} {x : Nat} {l : List Nat} (h : Fits s x l) : s.wlog x ≠ none := by
  obtain ⟨L, hL, _⟩ := h
  simp [hL]

/-- Fits carries over to a state that keeps every started writer's base and extends its log. -/
theorem fits_mono {s s' : Sys} {x : Nat} {l : List Nat} (h : Fits s x l)
    (hw : ∀ L, s.wlog x = some L → ∃ L', s'.wlog x = some L' ∧ L <+: L')
    (hb : s.wlog x ≠ none → s'.base x = s.base x) : Fits s' x l := by
  obtain ⟨L, hL, h1, h2⟩ := h
  obtain ⟨L', hL', h3⟩ := hw L hL
  exact ⟨L', hL', by rw [hb (by simp [hL])]; exact h1, h2.trans h3⟩

theorem best_mem (rs : List Reply) (b : Reply) (h : best rs = some b) :
    b ∈ rs ∧ ∀ r ∈ rs, Up r b := by
  induction rs generalizing b with
  | nil => simp [best] at h
  | cons r rs ih =>
    simp only [best] at h
    cases hb : best rs with
    | none =>
      rw [hb] at h
      simp only [Option.some.injEq] at h
      subst h
      have : rs = [] := by
        cases rs with
        | nil => rfl
        | cons r' rs' =>
          simp only [best] at hb
          split at hb <;> (try split at hb) <;> simp at hb
      subst this
      refine ⟨by simp, ?_⟩
      intro r' hr'
      simp at hr'
      subst hr'
      right; exact ⟨rfl, Nat.le_refl _⟩
    | some b' =>
      rw [hb] at h
      simp only at h
      obtain ⟨hm, hup⟩ := ih b' hb
      by_cases hbt : better r b' = true
      · simp only [hbt, ↓reduceIte, Option.some.injEq] at h
        subst h
        simp only [better, Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq] at hbt
        refine ⟨by simp, ?_⟩
        intro r' hr'
        simp only [List.mem_cons] at hr'
        rcases hr' with rfl | hr'
        · right; exact ⟨rfl, Nat.le_refl _⟩
        · have := hup r' hr'
          unfold Up at this ⊢
          omega
      · simp only [hbt, ↓reduceIte, Option.some.injEq, Bool.false_eq_true] at h
        subst h
        simp only [better, Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq] at hbt
        refine ⟨by simp [hm], ?_⟩
        intro r' hr'
        simp only [List.mem_cons] at hr'
        rcases hr' with rfl | hr'
        · unfold Up; omega
        · exact hup r' hr'

/-! ### Each step keeps the invariant -/

theorem init_inv (q : Quorums) : Inv q init where
  writer := by intro x L h; simp [init]
  nodeFits := by intro i; exact ⟨[], by simp [init], by simp [init], List.prefix_refl _⟩
  nodeProm := by intro i; simp [init]
  accFits := by intro i x l0 h; simp [init] at h
  accDom := by intro i x l0 h; simp [init] at h
  replyFits := by intro e r h; simp [init] at h
  replyDom := by intro e r h; simp [init] at h
  recovered := by
    intro x L hx h
    have hx0 : x ≠ 0 := by omega
    simp [init, hx0] at h
  acked := by intro e p h; simp [init] at h

theorem start_inv {q : Quorums} {s : Sys} (h : Inv q s) (n : Nat) : Inv q { s with next := n } :=
  ⟨h.writer, h.nodeFits, h.nodeProm, h.accFits, h.accDom, h.replyFits, h.replyDom, h.recovered,
    h.acked⟩

theorem seal_inv {q : Quorums} {s : Sys} (h : Inv q s) (e i : Nat) (hw : s.wlog e = none)
    (hp : (s.node i).promised ≤ e) :
    Inv q { s with
      node := upd s.node i { s.node i with promised := e }
      replies := upd s.replies e (s.replies e ++ [⟨i, (s.node i).epoch, (s.node i).log⟩]) } := by
  -- the node keeps its epoch, log, and accepted logs, and promises at least as much
  have hep : ∀ j, (upd s.node i { s.node i with promised := e } j).epoch = (s.node j).epoch := by
    intro j; by_cases hj : j = i <;> simp [upd, hj]
  have hlog : ∀ j, (upd s.node i { s.node i with promised := e } j).log = (s.node j).log := by
    intro j; by_cases hj : j = i <;> simp [upd, hj]
  have hacc : ∀ j, (upd s.node i { s.node i with promised := e } j).acc = (s.node j).acc := by
    intro j; by_cases hj : j = i <;> simp [upd, hj]
  have hprom : ∀ j, (s.node j).promised ≤ (upd s.node i { s.node i with promised := e } j).promised := by
    intro j; by_cases hj : j = i <;> simp [upd, hj] <;> subst hj <;> exact hp
  have hfits : ∀ x l, Fits s x l → Fits { s with
      node := upd s.node i { s.node i with promised := e }
      replies := upd s.replies e (s.replies e ++ [⟨i, (s.node i).epoch, (s.node i).log⟩]) } x l :=
    fun _ _ hf => hf
  constructor <;> dsimp only
  · exact h.writer
  · intro j; rw [hep, hlog]; exact h.nodeFits j
  · intro j
    by_cases hj : j = i
    · subst hj; simp only [upd_same]; exact Nat.le_trans (h.nodeProm j) hp
    · rw [upd_other _ _ _ _ hj]; exact h.nodeProm j
  · intro j x l0 ha; rw [hacc] at ha; exact h.accFits j x l0 ha
  · intro j x l0 ha; rw [hacc] at ha; rw [hep, hlog]; exact h.accDom j x l0 ha
  · intro e' r hr
    by_cases he : e' = e
    · subst he
      simp only [upd_same, List.mem_append, List.mem_singleton] at hr
      rcases hr with hr | rfl
      · obtain ⟨h1, h2, h3⟩ := h.replyFits e' r hr
        exact ⟨hfits _ _ h1, h2, Nat.le_trans h3 (hprom _)⟩
      · refine ⟨hfits _ _ (h.nodeFits i), ?_, by simp [upd_same]⟩
        have h1 := h.nodeProm i
        have h2 := fits_wlog (h.nodeFits i)
        have : (s.node i).epoch ≠ e' := fun hc => h2 (by rw [hc]; exact hw)
        show (s.node i).epoch < e'
        omega
    · rw [upd_other _ _ _ _ he] at hr
      obtain ⟨h1, h2, h3⟩ := h.replyFits e' r hr
      exact ⟨hfits _ _ h1, h2, Nat.le_trans h3 (hprom _)⟩
  · intro e' r hr x l0 ha hx
    rw [hacc] at ha
    by_cases he : e' = e
    · subst he
      simp only [upd_same, List.mem_append, List.mem_singleton] at hr
      rcases hr with hr | rfl
      · exact h.replyDom e' r hr x l0 ha hx
      · exact h.accDom i x l0 ha
    · rw [upd_other _ _ _ _ he] at hr
      exact h.replyDom e' r hr x l0 ha hx
  · intro x L hx hL
    have hxe : x ≠ e := fun hc => by rw [hc] at hL; rw [hw] at hL; cases hL
    obtain ⟨m, rb, h1, h2, h3, h4, h5⟩ := h.recovered x L hx hL
    refine ⟨m, rb, h1, ?_, h3, ?_, ?_⟩
    · show rb ∈ upd s.replies e _ x
      rw [upd_other _ _ _ _ hxe]; exact h2
    · intro j hj
      show ∃ r ∈ upd s.replies e _ x, r.node = j
      rw [upd_other _ _ _ _ hxe]; exact h4 j hj
    · intro r hr
      change r ∈ upd s.replies e _ x at hr
      rw [upd_other _ _ _ _ hxe] at hr
      exact h5 r hr
  · intro e' p hp'
    obtain ⟨m, hm, hall⟩ := h.acked e' p hp'
    exact ⟨m, hm, fun j hj => by rw [hacc]; exact hall j hj⟩

theorem recover_inv {q : Quorums} {s : Sys} (h : Inv q s) (e : Nat) (m : List Nat) (rb : Reply)
    (hw : s.wlog e = none) (hq : q.isQ m = true) (hall : ∀ i ∈ m, ∃ r ∈ s.replies e, r.node = i)
    (hb : best ((s.replies e).filter fun r => m.contains r.node) = some rb) :
    Inv q { s with wlog := upd s.wlog e (some rb.log), base := upd s.base e rb.log } := by
  have hfits : ∀ x l, Fits s x l →
      Fits { s with wlog := upd s.wlog e (some rb.log), base := upd s.base e rb.log } x l := by
    intro x l hf
    have hxe : x ≠ e := fun hc => fits_wlog hf (by rw [hc]; exact hw)
    apply fits_mono hf
    · intro L hL
      exact ⟨L, by show upd s.wlog e _ x = _; rw [upd_other _ _ _ _ hxe]; exact hL, List.prefix_refl _⟩
    · intro _; show upd s.base e _ x = _; rw [upd_other _ _ _ _ hxe]
  obtain ⟨hbm, hbup⟩ := best_mem _ rb hb
  constructor <;> dsimp only
  · intro x L hL
    change upd s.wlog e _ x = _ at hL
    show upd s.base e _ x <+: L
    by_cases hx : x = e
    · subst hx; rw [upd_same] at hL; cases hL; rw [upd_same]; exact List.prefix_refl _
    · rw [upd_other _ _ _ _ hx] at hL; rw [upd_other _ _ _ _ hx]; exact h.writer x L hL
  · intro j; exact hfits _ _ (h.nodeFits j)
  · exact h.nodeProm
  · intro j x l0 ha; exact hfits _ _ (h.accFits j x l0 ha)
  · exact h.accDom
  · intro e' r hr
    obtain ⟨h1, h2, h3⟩ := h.replyFits e' r hr
    exact ⟨hfits _ _ h1, h2, h3⟩
  · exact h.replyDom
  · intro x L hx hL
    change upd s.wlog e _ x = _ at hL
    by_cases hxe : x = e
    · subst hxe
      simp only [List.mem_filter, List.contains_iff_mem] at hbm
      refine ⟨m, rb, hq, hbm.1, by show _ = upd s.base x _ x; rw [upd_same], hall, ?_⟩
      intro r hr hrm
      exact hbup r (by simp [hr, hrm])
    · rw [upd_other _ _ _ _ hxe] at hL
      obtain ⟨m', rb', h1, h2, h3, h4, h5⟩ := h.recovered x L hx hL
      exact ⟨m', rb', h1, h2, by rw [h3]; show _ = upd s.base e _ x; rw [upd_other _ _ _ _ hxe],
        h4, h5⟩
  · exact h.acked

theorem append_inv {q : Quorums} {s : Sys} (h : Inv q s) (e : Nat) (L xs : List Nat)
    (hL : s.wlog e = some L) : Inv q { s with wlog := upd s.wlog e (some (L ++ xs)) } := by
  have hfits : ∀ x l, Fits s x l → Fits { s with wlog := upd s.wlog e (some (L ++ xs)) } x l := by
    intro x l hf
    apply fits_mono hf
    · intro L' hL'
      by_cases hx : x = e
      · subst hx
        rw [hL] at hL'; cases hL'
        exact ⟨L ++ xs, by show upd s.wlog x _ x = _; rw [upd_same], List.prefix_append _ _⟩
      · exact ⟨L', by show upd s.wlog e _ x = _; rw [upd_other _ _ _ _ hx]; exact hL',
          List.prefix_refl _⟩
    · intro _; rfl
  constructor <;> dsimp only
  · intro x L' hL'
    change upd s.wlog e _ x = _ at hL'
    by_cases hx : x = e
    · subst hx; rw [upd_same] at hL'; cases hL'
      exact (h.writer x L hL).trans (List.prefix_append _ _)
    · rw [upd_other _ _ _ _ hx] at hL'; exact h.writer x L' hL'
  · intro j; exact hfits _ _ (h.nodeFits j)
  · exact h.nodeProm
  · intro j x l0 ha; exact hfits _ _ (h.accFits j x l0 ha)
  · exact h.accDom
  · intro e' r hr
    obtain ⟨h1, h2, h3⟩ := h.replyFits e' r hr
    exact ⟨hfits _ _ h1, h2, h3⟩
  · exact h.replyDom
  · intro x L' hx hL'
    change upd s.wlog e _ x = _ at hL'
    by_cases hxe : x = e
    · subst hxe; exact h.recovered x L hx hL
    · rw [upd_other _ _ _ _ hxe] at hL'; exact h.recovered x L' hx hL'
  · exact h.acked

theorem deliver_inv {q : Quorums} {s : Sys} (h : Inv q s) (e i n : Nat) (L : List Nat)
    (hL : s.wlog e = some L) (hbase : (s.base e).length ≤ n)
    (hp : (s.node i).promised ≤ e) (hnew : (s.node i).epoch < e ∨ (s.node i).log.length < n) :
    Inv q { s with node := upd s.node i ⟨e, e, L.take n, (s.node i).acc ++ [(e, L.take n)]⟩ } := by
  have hfits : ∀ x l, Fits s x l →
      Fits { s with node := upd s.node i ⟨e, e, L.take n, (s.node i).acc ++ [(e, L.take n)]⟩ } x l :=
    fun _ _ hf => hf
  have hnewFits : Fits s e (L.take n) :=
    ⟨L, hL, prefix_take_of_prefix n (h.writer e L hL) hbase, List.take_prefix n L⟩
  have hprom : ∀ j, (s.node j).promised ≤
      (upd s.node i ⟨e, e, L.take n, (s.node i).acc ++ [(e, L.take n)]⟩ j).promised := by
    intro j; by_cases hj : j = i
    · subst hj; rw [upd_same]; exact hp
    · rw [upd_other _ _ _ _ hj]; exact Nat.le_refl _
  have hacc : ∀ j a, a ∈ (s.node j).acc →
      a ∈ (upd s.node i ⟨e, e, L.take n, (s.node i).acc ++ [(e, L.take n)]⟩ j).acc := by
    intro j a ha; by_cases hj : j = i
    · subst hj; rw [upd_same]; simp [ha]
    · rw [upd_other _ _ _ _ hj]; exact ha
  constructor <;> dsimp only
  · exact h.writer
  · intro j; by_cases hj : j = i
    · subst hj; rw [upd_same]; exact hnewFits
    · rw [upd_other _ _ _ _ hj]; exact h.nodeFits j
  · intro j; by_cases hj : j = i
    · subst hj; rw [upd_same]; exact Nat.le_refl _
    · rw [upd_other _ _ _ _ hj]; exact h.nodeProm j
  · intro j x l0 ha; by_cases hj : j = i
    · subst hj; rw [upd_same] at ha
      simp only [List.mem_append, List.mem_singleton, Prod.mk.injEq] at ha
      rcases ha with ha | ⟨rfl, rfl⟩
      · exact h.accFits j x l0 ha
      · exact hnewFits
    · rw [upd_other _ _ _ _ hj] at ha; exact h.accFits j x l0 ha
  · intro j x l0 ha; by_cases hj : j = i
    · subst hj; rw [upd_same] at ha ⊢
      simp only [List.mem_append, List.mem_singleton, Prod.mk.injEq] at ha
      rcases ha with ha | ⟨rfl, rfl⟩
      · have hd := h.accDom j x l0 ha
        have hpe := h.nodeProm j
        unfold Dom at hd ⊢
        rcases hd with hd | ⟨rfl, hpre⟩
        · left; show x < e; omega
        · rcases hnew with hlt | hlen
          · left; exact hlt
          · by_cases heq : (s.node j).epoch = e
            · right; refine ⟨heq, hpre.trans ?_⟩
              obtain ⟨L', hL', _, hpL⟩ := h.nodeFits j
              rw [heq, hL] at hL'; cases hL'
              exact prefix_take_of_prefix n hpL (Nat.le_of_lt hlen)
            · left; show (s.node j).epoch < e; omega
      · right; exact ⟨rfl, List.prefix_refl _⟩
    · rw [upd_other _ _ _ _ hj] at ha ⊢; exact h.accDom j x l0 ha
  · intro e' r hr
    obtain ⟨h1, h2, h3⟩ := h.replyFits e' r hr
    exact ⟨hfits _ _ h1, h2, Nat.le_trans h3 (hprom _)⟩
  · intro e' r hr x l0 ha hx
    by_cases hj : r.node = i
    · have h3 := (h.replyFits e' r hr).2.2
      rw [hj] at ha h3
      rw [upd_same] at ha
      simp only [List.mem_append, List.mem_singleton, Prod.mk.injEq] at ha
      rcases ha with ha | ⟨rfl, rfl⟩
      · exact h.replyDom e' r hr x l0 (by rw [hj]; exact ha) hx
      · omega
    · change (x, l0) ∈ (upd s.node i _ r.node).acc at ha
      rw [upd_other _ _ _ _ hj] at ha
      exact h.replyDom e' r hr x l0 ha hx
  · exact h.recovered
  · intro e' p hp'
    obtain ⟨m, hm, hall⟩ := h.acked e' p hp'
    refine ⟨m, hm, fun j hj => ?_⟩
    obtain ⟨l0, ha, hpre⟩ := hall j hj
    exact ⟨l0, hacc j _ ha, hpre⟩

theorem ack_inv {q : Quorums} {s : Sys} (h : Inv q s) (e n : Nat) (m : List Nat) (L : List Nat)
    (hL : s.wlog e = some L) (hq : q.isQ m = true)
    (hall : ∀ i ∈ m, ∃ a ∈ (s.node i).acc, a.1 = e ∧ n ≤ a.2.length) :
    Inv q { s with acked := s.acked ++ [(e, L.take n)] } := by
  constructor <;> dsimp only
  · exact h.writer
  · exact h.nodeFits
  · exact h.nodeProm
  · exact h.accFits
  · exact h.accDom
  · exact h.replyFits
  · exact h.replyDom
  · exact h.recovered
  · intro e' p hp'
    simp only [List.mem_append, List.mem_singleton, Prod.mk.injEq] at hp'
    rcases hp' with hp' | ⟨rfl, rfl⟩
    · exact h.acked e' p hp'
    · refine ⟨m, hq, fun i hi => ?_⟩
      obtain ⟨⟨x, l0⟩, ha, hx, hlen⟩ := hall i hi
      simp only at hx hlen
      subst hx
      obtain ⟨L', hL', _, hpL⟩ := h.accFits i x l0 ha
      rw [hL] at hL'; cases hL'
      exact ⟨l0, ha, take_prefix_of_prefix n hpL hlen⟩

theorem step_inv {q : Quorums} {s s' : Sys} (h : Inv q s) (a : Action) (hs : step q s a = some s') :
    Inv q s' := by
  cases a with
  | start e =>
    simp only [step] at hs
    split at hs
    · cases hs; exact start_inv h _
    · cases hs
  | sealNode e i =>
    simp only [step] at hs
    split at hs
    · next hc =>
      cases hs
      exact seal_inv h e i (by simpa using hc.2.1) hc.2.2
    · cases hs
  | recover e m =>
    simp only [step] at hs
    split at hs
    · next hc =>
      split at hs
      · next rb hb =>
        cases hs
        simp only [List.all_eq_true, List.any_eq_true, beq_iff_eq] at hc
        exact recover_inv h e m rb (by simpa using hc.1) hc.2.1 hc.2.2 hb
      · cases hs
    · cases hs
  | append e xs =>
    simp only [step] at hs
    split at hs
    · next L hL => cases hs; exact append_inv h e L xs hL
    · cases hs
  | deliver e i n =>
    simp only [step] at hs
    split at hs
    · next L hL =>
      split at hs
      · next hc => cases hs; exact deliver_inv h e i n L hL hc.1 hc.2.2.1 hc.2.2.2
      · cases hs
    · cases hs
  | ack e n m =>
    simp only [step] at hs
    split at hs
    · next L hL =>
      split at hs
      · next hc =>
        cases hs
        simp only [List.all_eq_true, List.any_eq_true, Bool.and_eq_true, beq_iff_eq,
          decide_eq_true_eq] at hc
        exact ack_inv h e n m L hL hc.1 hc.2.2
      · cases hs
    · cases hs

theorem run_inv (q : Quorums) (s : Sys) (acts : List Action) (h : Inv q s) : Inv q (run q s acts) := by
  induction acts generalizing s with
  | nil => exact h
  | cons a acts ih =>
    apply ih
    show Inv q ((step q s a).getD s)
    cases hs : step q s a with
    | none => exact h
    | some s' => exact step_inv h a hs

/-! ### Safety -/

/-- A prefix acknowledged in epoch e is in the base of every later epoch that recovered. -/
theorem acked_in_base {q : Quorums} {s : Sys} (h : Inv q s) :
    ∀ x e p L, (e, p) ∈ s.acked → e < x → s.wlog x = some L → p <+: s.base x := by
  intro x
  induction x using Nat.strongRecOn with
  | ind x ih =>
    intro e p L hack hex hL
    obtain ⟨m, rb, hq, hrb, hbase, hcover, hup⟩ := h.recovered x L (by omega) hL
    obtain ⟨ma, hqa, hacc⟩ := h.acked e p hack
    obtain ⟨j, hja, hjm⟩ := q.inter ma m hqa hq
    obtain ⟨l0, hl0, hpl0⟩ := hacc j hja
    obtain ⟨r, hr, hrn⟩ := hcover j hjm
    have hdom := h.replyDom x r hr e l0 (by rw [hrn]; exact hl0) hex
    have hupr := hup r hr (by rw [hrn]; exact hjm)
    obtain ⟨⟨Lb, hLb, hbb, hrbL⟩, hbx, _⟩ := h.replyFits x rb hrb
    rw [← hbase]
    unfold Dom at hdom
    unfold Up at hupr
    by_cases hlt : e < rb.epoch
    · exact (ih rb.epoch hbx e p Lb hack hlt hLb).trans hbb
    · have he : e = rb.epoch := by omega
      have hre : r.epoch = e := by omega
      have hpre : l0 <+: r.log := by
        rcases hdom with hd | hd
        · omega
        · exact hd.2
      obtain ⟨⟨Lr, hLr, _, hrL⟩, _, _⟩ := h.replyFits x r hr
      have hlen : r.log.length ≤ rb.log.length := by omega
      rw [hre, he, hLb] at hLr
      cases hLr
      exact hpl0.trans (hpre.trans (List.prefix_of_prefix_length_le hrL hrbL hlen))

/-- No acknowledged commit is lost: in any run, a prefix acknowledged in epoch e is a prefix of
the log of every later epoch. -/
theorem acked_in_later (q : Quorums) (acts : List Action) (e x : Nat) (p L : List Nat)
    (hack : (e, p) ∈ (run q init acts).acked) (hex : e < x)
    (hL : (run q init acts).wlog x = some L) : p <+: L :=
  have h := run_inv q init acts (init_inv q)
  (acked_in_base h x e p L hack hex hL).trans (h.writer x L hL)

/-- A node that replied to the seal of epoch x takes no log of an earlier epoch. -/
theorem sealed_rejects (q : Quorums) (acts : List Action) (x e n : Nat) (r : Reply)
    (hr : r ∈ (run q init acts).replies x) (hex : e < x) :
    step q (run q init acts) (.deliver e r.node n) = none := by
  have h3 := ((run_inv q init acts (init_inv q)).replyFits x r hr).2.2
  simp only [step]
  split
  · split
    · next hc => have := hc.2.2.1; omega
    · rfl
  · rfl

end Wvlet.Oltp.Epoch
