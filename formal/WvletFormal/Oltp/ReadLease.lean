/-
Licensed under the Apache License, Version 2.0.

When a writer of the replicated log may answer reads, so that nobody reads an old state after the next
writer opened. The epochs (`Epoch.lean`) keep a replaced writer from committing, but it need not hear
that it was replaced.

Each node notes when it last heard from the writer it promised its log to (`heard`; `got` is when it
really did). The writer notes when it sent the last request that the node answered (`sent`), which is
earlier. A writer `serves`
while more than half of the nodes answered a request that it sent less than `T` ago. The next writer
`opens` once more than half of the nodes promised it their log and haven't heard from the old writer
for `T`.

- `no_read_after_open`: once the next writer may open, the old one never serves again, whatever is
  delayed or lost.
- `late_request_reads_old`: that fails when the next writer looks at the silence before the nodes
  promised it their log.
- `answer_time_reads_old`: it fails when the writer counts from the answer.

The clocks may differ, but must run equally fast, so the code adds a margin. A node that restarts, also
with an empty disk, takes its start for `heard`, which is later than what it forgot.
-/

namespace Wvlet.Oltp.ReadLease

structure State (n : Nat) where
  now : Nat
  got : Fin n → Nat
  heard : Fin n → Nat
  sent : Fin n → Nat
  sealed : Fin n → Bool

inductive Step (n : Nat) where
  | tick
  /-- Node i hears a request that the old writer sent at `at`. -/
  | hear (i : Fin n) (at_ : Nat)
  /-- The old writer gets the answer to a request that it sent at `at` and that node i heard. -/
  | answer (i : Fin n) (at_ : Nat)
  /-- Node i promises its log to the next writer. -/
  | promise (i : Fin n)
  /-- Node i starts again. -/
  | restart (i : Fin n)

def set {α : Type} {n : Nat} (f : Fin n → α) (i : Fin n) (a : α) : Fin n → α :=
  fun j => if j = i then a else f j

def step {n : Nat} (s : State n) : Step n → Option (State n)
  | .tick => some { s with now := s.now + 1 }
  | .hear i t =>
    if t ≤ s.now ∧ s.sealed i = false then
      some { s with got := set s.got i s.now, heard := set s.heard i s.now } else none
  | .answer i t => if t ≤ s.got i then some { s with sent := set s.sent i t } else none
  | .promise i => some { s with sealed := set s.sealed i true }
  | .restart i => some { s with heard := set s.heard i s.now }

def run {n : Nat} (s : State n) (steps : List (Step n)) : State n :=
  steps.foldl (fun s a => (step s a).getD s) s

def count {n : Nat} (p : Fin n → Bool) : Nat := (List.finRange n).countP p

def isMajority {n : Nat} (p : Fin n → Bool) : Bool := decide (n < 2 * count p)

def serves {n : Nat} (T : Nat) (s : State n) : Bool :=
  isMajority fun i => decide (s.now < s.sent i + T)

def opens {n : Nat} (T : Nat) (s : State n) : Bool :=
  isMajority fun i => s.sealed i && decide (s.heard i + T ≤ s.now)

theorem countP_both {α : Type} (p q : α → Bool) (l : List α)
    (h : ∀ a ∈ l, ¬(p a = true ∧ q a = true)) : l.countP p + l.countP q ≤ l.length := by
  induction l with
  | nil => simp
  | cons a l ih =>
    have hl := ih fun b hb => h b (List.mem_cons_of_mem a hb)
    have ha := h a List.mem_cons_self
    simp only [List.countP_cons, List.length_cons]
    cases hp : p a <;> cases hq : q a <;> simp_all <;> omega

/-- Two majorities share a node. -/
theorem majorities_meet {n : Nat} {p q : Fin n → Bool} (hp : isMajority p = true)
    (hq : isMajority q = true) : ∃ i, p i = true ∧ q i = true := by
  unfold isMajority count at hp hq
  have hp := of_decide_eq_true hp
  have hq := of_decide_eq_true hq
  apply Classical.byContradiction
  intro hn
  have := countP_both p q (List.finRange n) fun a _ h => hn ⟨a, h⟩
  simp only [List.length_finRange] at this
  omega

def Inv {n : Nat} (s : State n) : Prop :=
  ∀ i, s.sent i ≤ s.got i ∧ s.got i ≤ s.heard i ∧ s.heard i ≤ s.now

/-- A node that promised its log and heard nothing for `T` hears nothing from the old writer again. -/
def Gone {n : Nat} (T : Nat) (s : State n) (i : Fin n) : Prop :=
  s.sealed i = true ∧ s.got i + T ≤ s.now

theorem step_inv {n : Nat} {s s' : State n} (a : Step n) (hi : Inv s) (h : step s a = some s') :
    Inv s' := by
  intro j
  have hj := hi j
  cases a <;> simp only [step] at h
  case tick => cases h; exact ⟨hj.1, hj.2.1, Nat.le_succ_of_le hj.2.2⟩
  case hear i t =>
    split at h <;> cases h
    simp only [set]; split <;> omega
  case answer i t =>
    split at h <;> cases h
    simp only [set]; split
    · subst_vars; omega
    · exact hj
  case promise i => cases h; exact hj
  case restart i => cases h; simp only [set]; split <;> omega

theorem run_inv {n : Nat} {s : State n} (hi : Inv s) (steps : List (Step n)) :
    Inv (run s steps) := by
  induction steps generalizing s with
  | nil => exact hi
  | cons a l ih =>
    simp only [run, List.foldl_cons]
    cases h : step s a with
    | none => exact ih hi
    | some s' => exact ih (step_inv a hi h)

theorem step_gone {n : Nat} {T : Nat} {s s' : State n} (a : Step n) {i : Fin n} (hg : Gone T s i)
    (h : step s a = some s') : Gone T s' i := by
  obtain ⟨hs, ht⟩ := hg
  cases a <;> simp only [step] at h
  case tick => cases h; exact ⟨hs, Nat.le_succ_of_le ht⟩
  case hear j t =>
    split at h
    · rename_i hc
      cases h
      have hne : i ≠ j := by rintro rfl; simp [hs] at hc
      exact ⟨hs, by simpa [set, hne] using ht⟩
    · cases h
  case answer j t => split at h <;> cases h; exact ⟨hs, ht⟩
  case promise j =>
    cases h
    refine ⟨?_, ht⟩
    simp only [set]; split
    · rfl
    · exact hs
  case restart j => cases h; exact ⟨hs, ht⟩

theorem run_gone {n : Nat} {T : Nat} {s : State n} {i : Fin n} (hg : Gone T s i)
    (steps : List (Step n)) : Gone T (run s steps) i := by
  induction steps generalizing s with
  | nil => exact hg
  | cons a l ih =>
    simp only [run, List.foldl_cons]
    cases h : step s a with
    | none => exact ih hg
    | some s' => exact ih (step_gone a hg h)

/-- Once the next writer may open, the old one never serves again. -/
theorem no_read_after_open {n : Nat} {T : Nat} {s : State n} (hi : Inv s) (ho : opens T s = true)
    (later : List (Step n)) : serves T (run s later) = false := by
  apply Bool.eq_false_iff.mpr
  intro hv
  obtain ⟨i, h1, h2⟩ := majorities_meet ho hv
  simp only [Bool.and_eq_true, decide_eq_true_eq] at h1 h2
  have hg := run_gone (T := T) (i := i) ⟨h1.1, by have := hi i; omega⟩ later
  have := run_inv hi later i
  have := hg.2
  omega

def init : State 3 :=
  { now := 0, got := fun _ => 0, heard := fun _ => 0, sent := fun _ => 0, sealed := fun _ => false }

theorem init_inv : Inv init := fun _ => ⟨Nat.le_refl 0, Nat.le_refl 0, Nat.le_refl 0⟩

/-- The rule without the promises: a majority is silent, and the promises come later. -/
def opensEarly {n : Nat} (T : Nat) (s : State n) : Bool :=
  isMajority fun i => decide (s.heard i + T ≤ s.now)

theorem late_request_reads_old :
    let s := run init [.tick, .tick]
    opensEarly 2 s = true ∧
      serves 2 (run s [.hear 0 2, .hear 1 2, .answer 0 2, .answer 1 2, .promise 0, .promise 1]) = true := by
  decide

/-- The rule of a writer that counts from when it got the answers, at `at_`. -/
def servesFrom {n : Nat} (T : Nat) (s : State n) (at_ : Fin n → Nat) : Bool :=
  isMajority fun i => decide (s.now < at_ i + T)

theorem answer_time_reads_old :
    let s := run init [.hear 0 0, .hear 1 0, .promise 0, .promise 1, .tick, .answer 0 0, .answer 1 0, .tick]
    opens 2 s = true ∧ servesFrom 2 s (fun _ => 1) = true ∧ serves 2 s = false := by
  decide

/-- The next writer can open, and the old one can serve before that. -/
example : serves 2 init = true ∧ opens 2 (run init [.promise 0, .promise 2, .tick, .tick]) = true := by
  decide

end Wvlet.Oltp.ReadLease
