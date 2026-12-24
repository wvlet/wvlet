/-
Licensed under the Apache License, Version 2.0.

Model of where and when the server starts tasks on machines (`wvlet.lang.server.job.TaskPlacement`).
A task asks for CPUs and memory, may need its machine alone, and names the machines it may run on.
A machine can set some of its CPUs apart for benchmarks (its benchmark cores). A task that asks for
them gets all of them, at most one has them at a time, and the others share the remaining CPUs.

Tasks wait in one line. One that can't start yet holds a machine: no younger task starts there, so
the machine drains until the older one fits. Without this, a stream of small tasks would keep a
benchmark, which needs the machine alone, waiting forever.
-/

namespace Wvlet.JobQueue.Placement

structure Machine where
  cpus : Nat
  memory : Nat
  /-- Of the CPUs, those that a benchmark can have for itself. 0 for none -/
  benchCores : Nat := 0
  deriving Repr

/-- The machines by number, and those whose runner answers now. -/
structure Fleet where
  machine : Nat → Machine
  live : Nat → Bool

structure Task where
  id : Nat
  cpus : Nat
  memory : Nat
  alone : Bool
  /-- Whether it asks for the benchmark cores -/
  bench : Bool := false
  machines : List Nat
  deriving DecidableEq, Repr

/-- A task on the machine that got it. -/
abbrev Placed := Task × Nat

/-- Waiting tasks, oldest first, and those given to a machine. -/
structure State where
  waiting : List Task
  running : List Placed

def on (m : Nat) (running : List Placed) : List Task :=
  (running.filter (·.2 == m)).map (·.1)

/-- The CPUs that task `t` takes on machine `c`: a benchmark all benchmark cores, however few it needs. -/
def cpusOn (c : Machine) (t : Task) : Nat := if t.bench then c.benchCores else t.cpus

def cpusOf (c : Machine) (ts : List Task) : Nat := (ts.map (cpusOn c)).sum
def memoryOf (ts : List Task) : Nat := (ts.map (·.memory)).sum

/-- Whether tasks `ts` may share machine `c`. -/
def Fits (c : Machine) (ts : List Task) : Prop :=
  cpusOf c ts ≤ c.cpus ∧ memoryOf ts ≤ c.memory ∧ ((∃ t ∈ ts, t.alone = true) → ts.length ≤ 1) ∧
    (ts.filter (·.bench)).length ≤ 1

/-- Whether machine `m` takes task `t` beside what it runs. -/
def hasRoom (f : Fleet) (running : List Placed) (t : Task) (m : Nat) : Bool :=
  let here := on m running
  (here.isEmpty || (!t.alone && here.all (!·.alone))) &&
    decide (cpusOf (f.machine m) here + cpusOn (f.machine m) t ≤ (f.machine m).cpus) &&
    decide (memoryOf here + t.memory ≤ (f.machine m).memory) &&
    (!t.bench || here.all (!·.bench))

/-- Whether task `t` fits on machine `c` when nothing else runs there. -/
def suits (c : Machine) (t : Task) : Bool :=
  decide (cpusOn c t ≤ c.cpus) && decide (t.memory ≤ c.memory) &&
    (!t.bench || decide (0 < c.benchCores ∧ t.cpus ≤ c.benchCores))

/-- The machines task `t` can run on once they are free, except those that older tasks hold. -/
def candidates (f : Fleet) (t : Task) (held : List Nat) : List Nat :=
  t.machines.filter fun m =>
    f.live m && suits (f.machine m) t && !held.contains m

def load (running : List Placed) (m : Nat) : Nat := (on m running).length

/-- The machine with the fewest tasks, the first one on a tie. -/
def least (running : List Placed) : List Nat → Option Nat
  | [] => none
  | m :: ms => some (ms.foldl (fun b x => if load running x < load running b then x else b) m)

/-- The next task to start, and its machine. -/
def pickFrom (f : Fleet) (running : List Placed) : List Task → List Nat → Option Placed
  | [], _ => none
  | t :: ts, held =>
    let ms := candidates f t held
    match least running (ms.filter (hasRoom f running t)) with
    | some m => some (t, m)
    | none =>
      match least running ms with
      | some h => pickFrom f running ts (h :: held)
      | none => pickFrom f running ts held

def pick (f : Fleet) (s : State) : Option Placed := pickFrom f s.running s.waiting []

/-- The machines held once every task of `ts` has to wait. -/
def heldBy (f : Fleet) (running : List Placed) : List Task → List Nat → List Nat
  | [], held => held
  | t :: ts, held =>
    match least running (candidates f t held) with
    | some h => heldBy f running ts (h :: held)
    | none => heldBy f running ts held

/-! ## The operations -/

def submit (t : Task) (s : State) : State := { s with waiting := s.waiting ++ [t] }

def startNext (f : Fleet) (s : State) : Option (Placed × State) :=
  (pick f s).map fun p =>
    (p, { waiting := s.waiting.filter (·.id != p.1.id), running := p :: s.running })

/-- Drops a waiting task, or frees the machine of one that ended. -/
def remove (id : Nat) (s : State) : State :=
  { waiting := s.waiting.filter (·.id != id), running := s.running.filter (·.1.id != id) }

/-- Puts a task back in its place in the line: its runner was lost before it started. -/
def giveBack (id : Nat) (s : State) : State :=
  match s.running.find? (·.1.id == id) with
  | none => s
  | some (t, _) =>
    { waiting := s.waiting.filter (·.id < id) ++ t :: s.waiting.filter (id < ·.id),
      running := s.running.filter (·.1.id != id) }

/-! ## The choice -/

theorem least_spec (running : List Placed) : ∀ (ms : List Nat) (m : Nat),
    least running ms = some m → m ∈ ms ∧ ∀ x ∈ ms, load running m ≤ load running x := by
  intro ms m h
  cases ms with
  | nil => simp [least] at h
  | cons a as =>
    simp only [least, Option.some.injEq] at h
    subst h
    induction as generalizing a with
    | nil => simp
    | cons b bs ih =>
      simp only [List.foldl_cons]
      split
      next hlt =>
        obtain ⟨h1, h2⟩ := ih b
        refine ⟨List.mem_cons_of_mem _ h1, fun x hx => ?_⟩
        rcases List.mem_cons.mp hx with rfl | hx
        · exact Nat.le_trans (h2 b (by simp)) (Nat.le_of_lt hlt)
        · exact h2 x hx
      next hge =>
        obtain ⟨h1, h2⟩ := ih a
        refine ⟨?_, fun x hx => ?_⟩
        · rcases List.mem_cons.mp h1 with h | h
          · rw [h]; simp
          · exact List.mem_cons_of_mem _ (List.mem_cons_of_mem _ h)
        · rcases List.mem_cons.mp hx with rfl | hx
          · exact h2 x (by simp)
          · rcases List.mem_cons.mp hx with rfl | hx
            · exact Nat.le_trans (h2 a (by simp)) (by omega)
            · exact h2 x (List.mem_cons_of_mem _ hx)

theorem least_none (running : List Placed) (ms : List Nat) :
    least running ms = none ↔ ms = [] := by
  cases ms <;> simp [least]

/-- A task starts only on a live machine it names, that has room and that no older task holds. -/
theorem pickFrom_spec {f : Fleet} {running : List Placed} : ∀ {ts : List Task} {held : List Nat}
    {t : Task} {m : Nat}, pickFrom f running ts held = some (t, m) →
      t ∈ ts ∧ m ∈ t.machines ∧ f.live m = true ∧ hasRoom f running t m = true ∧ m ∉ held := by
  intro ts
  induction ts with
  | nil => intro held t m h; simp [pickFrom] at h
  | cons a as ih =>
    intro held t m h
    simp only [pickFrom] at h
    split at h
    next m' hm =>
      injection h with h; injection h with h1 h2; subst h1; subst h2
      have := (least_spec _ _ _ hm).1
      simp only [candidates, List.mem_filter, Bool.and_eq_true, Bool.not_eq_true',
        List.contains_eq_mem, decide_eq_false_iff_not] at this
      exact ⟨by simp, this.1.1, this.1.2.1.1, this.2, this.1.2.2⟩
    next =>
      split at h
      next =>
        obtain ⟨h1, h2, h3, h4, h5⟩ := ih h
        exact ⟨List.mem_cons_of_mem _ h1, h2, h3, h4, fun hc => h5 (List.mem_cons_of_mem _ hc)⟩
      next =>
        obtain ⟨h1, h2⟩ := ih h
        exact ⟨List.mem_cons_of_mem _ h1, h2⟩

/-- When none of the older tasks `ts` starts, the younger ones choose among the machines left. -/
theorem pickFrom_append {f : Fleet} {running : List Placed} : ∀ (ts us : List Task)
    (held : List Nat), pickFrom f running ts held = none →
      pickFrom f running (ts ++ us) held = pickFrom f running us (heldBy f running ts held) := by
  intro ts
  induction ts with
  | nil => intro us held _; rfl
  | cons a as ih =>
    intro us held h
    simp only [pickFrom] at h
    split at h
    next => cases h
    next hn =>
      simp only [List.cons_append, pickFrom, hn, heldBy]
      split at h
      next hm => simpa [hm] using ih us _ h
      next hm => simpa [hm] using ih us _ h

/-- No overtaking: a task never starts on a machine that one of the older tasks holds. -/
theorem no_overtaking {f : Fleet} {running : List Placed} {ts us : List Task} {t : Task} {m : Nat}
    (hw : pickFrom f running ts [] = none)
    (h : pickFrom f running (ts ++ us) [] = some (t, m)) : m ∉ heldBy f running ts [] := by
  rw [pickFrom_append ts us [] hw] at h
  exact (pickFrom_spec h).2.2.2.2

theorem hasRoom_idle {f : Fleet} {running : List Placed} {t : Task} {m : Nat}
    (hc : m ∈ candidates f t []) (hi : load running m = 0) : hasRoom f running t m = true := by
  have he : on m running = [] := List.eq_nil_of_length_eq_zero hi
  simp only [candidates, suits, List.mem_filter, Bool.and_eq_true, decide_eq_true_eq] at hc
  simp [hasRoom, he, cpusOf, memoryOf, hc.2.1.2.1.1, hc.2.1.2.1.2]

/-- The oldest task starts as soon as the machine it holds runs nothing. -/
theorem oldest_starts {f : Fleet} {running : List Placed} {t : Task} {ts : List Task} {h : Nat}
    (hh : least running (candidates f t []) = some h) (hi : load running h = 0) :
    ∃ m, pickFrom f running (t :: ts) [] = some (t, m) := by
  have hr := hasRoom_idle (least_spec _ _ _ hh).1 hi
  simp only [pickFrom]
  split
  next m _ => exact ⟨m, rfl⟩
  next hn =>
    rw [least_none] at hn
    have := List.mem_filter.mpr ⟨(least_spec _ _ _ hh).1, hr⟩
    rw [hn] at this; simp at this

theorem load_cons (p : Placed) (running : List Placed) (m : Nat) :
    load (p :: running) m = load running m + if p.2 = m then 1 else 0 := by
  by_cases h : p.2 = m <;> simp [load, on, h]

/--
While the oldest task waits, the machine it holds only drains: a start puts nothing there, so the
least loaded machine it could take never gets busier. With `oldest_starts`, it starts after the
tasks that machine runs now have ended, whatever is submitted meanwhile.
-/
theorem oldest_drains {f : Fleet} {running : List Placed} {t : Task} {ts : List Task}
    {p : Placed} {h h' : Nat} (hw : pickFrom f running [t] [] = none)
    (hp : pickFrom f running (t :: ts) [] = some p)
    (hh : least running (candidates f t []) = some h)
    (hh' : least (p :: running) (candidates f t []) = some h') :
    load (p :: running) h' ≤ load running h := by
  have hne : p.2 ≠ h := by
    have := no_overtaking (ts := [t]) (us := ts) (t := p.1) (m := p.2) hw (by simpa using hp)
    simp only [heldBy, hh, List.mem_singleton] at this
    exact this
  have := (least_spec _ _ _ hh').2 h (least_spec _ _ _ hh).1
  rw [load_cons p running h, ite_eq_right hne] at this
  simpa using this

/-- Ended tasks only lower a machine's load. -/
theorem load_filter_le (q : Placed → Bool) (running : List Placed) (m : Nat) :
    load (running.filter q) m ≤ load running m := by
  simp only [load, on, List.length_map]
  exact (List.filter_sublist.filter _).length_le

/-- Changes the machines a waiting task may use: a grant changed, or something outside locked one. -/
def allow (id : Nat) (machines : List Nat) (s : State) : State :=
  { s with waiting := s.waiting.map fun t => if t.id = id then { t with machines } else t }

/-! ## The system -/

inductive Event where
  | submit (t : Task)
  | start (live : Nat → Bool)
  | remove (id : Nat)
  | giveBack (id : Nat)
  | allow (id : Nat) (machines : List Nat)

def Event.apply (machine : Nat → Machine) : Event → State → State
  | .submit t, s => Placement.submit t s
  | .start live, s => ((startNext ⟨machine, live⟩ s).map (·.2)).getD s
  | .remove id, s => Placement.remove id s
  | .giveBack id, s => Placement.giveBack id s
  | .allow id ms, s => Placement.allow id ms s

inductive Reachable (machine : Nat → Machine) : State → Prop where
  | init : Reachable machine ⟨[], []⟩
  | step {s : State} (e : Event) : Reachable machine s → Reachable machine (e.apply machine s)

private theorem sum_sublist {as bs : List Nat} (h : as.Sublist bs) : as.sum ≤ bs.sum := by
  induction h with
  | slnil => simp
  | cons _ _ ih => simp; omega
  | cons_cons _ _ ih => simp; omega

theorem Fits.sublist {c : Machine} {as bs : List Task} (h : as.Sublist bs) (hf : Fits c bs) :
    Fits c as := by
  refine ⟨Nat.le_trans (sum_sublist (h.map _)) hf.1,
    Nat.le_trans (sum_sublist (h.map _)) hf.2.1, fun ⟨t, ht, ha⟩ => ?_,
    Nat.le_trans (h.filter _).length_le hf.2.2.2⟩
  exact Nat.le_trans h.length_le (hf.2.2.1 ⟨t, h.subset ht, ha⟩)

theorem Fits.add {f : Fleet} {running : List Placed} {t : Task} {m : Nat}
    (hf : Fits (f.machine m) (on m running)) (h : hasRoom f running t m = true) : Fits (f.machine m) (t :: on m running) := by
  simp only [hasRoom, Bool.and_eq_true, Bool.or_eq_true, decide_eq_true_eq] at h
  obtain ⟨⟨⟨h1, h2⟩, h3⟩, h4⟩ := h
  refine ⟨by simp only [cpusOf, List.map_cons, List.sum_cons] at *; omega,
    by simp only [memoryOf, List.map_cons, List.sum_cons] at *; omega, fun ⟨x, hx, ha⟩ => ?_, ?_⟩
  rotate_left
  · cases hb : t.bench with
    | false => simpa [hb] using hf.2.2.2
    | true =>
      have : (on m running).filter (·.bench) = [] := by
        rw [List.filter_eq_nil_iff]
        intro x hx
        have := List.all_eq_true.mp (h4.resolve_left (by simp [hb])) x hx
        simpa using this
      simp [hb, this]
  rcases h1 with h1 | h1
  · rw [List.isEmpty_iff] at h1; simp [h1]
  · obtain ⟨hn, hall⟩ := h1
    rcases List.mem_cons.mp hx with rfl | hx
    · simp [ha] at hn
    · have := List.all_eq_true.mp hall x hx; simp [ha] at this

theorem fits_filter {c : Machine} {running : List Placed} {m : Nat} (q : Placed → Bool)
    (h : Fits c (on m running)) : Fits c (on m (running.filter q)) :=
  h.sublist ((List.filter_sublist.filter _).map _)

/--
Under any interleaving, the tasks of a machine stay within its CPUs and memory, and a task that
needs the machine alone never shares it. At most one has the benchmark cores.
-/
theorem always_fits {machine : Nat → Machine} {s : State} (h : Reachable machine s) (m : Nat) :
    Fits (machine m) (on m s.running) := by
  induction h with
  | init => simp [Fits, on, cpusOf, memoryOf]
  | step e _ ih =>
    cases e with
    | submit t => exact ih
    | allow id ms => exact ih
    | remove id => exact fits_filter _ ih
    | giveBack id =>
      simp only [Event.apply, giveBack]
      split
      · exact ih
      · exact fits_filter _ ih
    | start live =>
      simp only [Event.apply, startNext, pick]
      cases hp : pickFrom ⟨machine, live⟩ _ _ [] with
      | none => simpa using ih
      | some p =>
        obtain ⟨t, k⟩ := p
        have hr := (pickFrom_spec hp).2.2.2.1
        by_cases hk : k = m
        · subst hk
          simpa [on, List.filter_cons] using Fits.add ih hr
        · simpa [on, List.filter_cons, hk] using ih

private theorem sum_split (g : Task → Nat) : ∀ ts : List Task,
    (ts.map g).sum = ((ts.filter (·.bench)).map g).sum + ((ts.filter (!·.bench)).map g).sum := by
  intro ts
  induction ts with
  | nil => rfl
  | cons a as ih => cases h : a.bench <;> simp [h, ih] <;> omega

/-- What runs beside a task on the benchmark cores fits on the other ones. -/
theorem beside_bench {machine : Nat → Machine} {s : State} (h : Reachable machine s) {m : Nat}
    {t : Task} (ht : t ∈ on m s.running) (hb : t.bench = true) :
    (((on m s.running).filter (!·.bench)).map (·.cpus)).sum + (machine m).benchCores ≤
      (machine m).cpus := by
  have hc := (always_fits h m).1
  rw [cpusOf, sum_split] at hc
  have h1 : (machine m).benchCores ≤
      (((on m s.running).filter (·.bench)).map (cpusOn (machine m))).sum := by
    have hm := List.mem_filter.mpr ⟨ht, hb⟩
    have := sum_sublist ((List.singleton_sublist.mpr hm).map (cpusOn (machine m)))
    simpa [cpusOn, hb] using this
  have h2 : ((on m s.running).filter (!·.bench)).map (cpusOn (machine m)) =
      ((on m s.running).filter (!·.bench)).map (·.cpus) := by
    apply List.map_congr_left
    intro x hx
    have := (List.mem_filter.mp hx).2
    simp at this
    simp [cpusOn, this]
  rw [h2] at hc
  omega

end Wvlet.JobQueue.Placement
