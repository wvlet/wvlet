/-
Licensed under the Apache License, Version 2.0.

Model of where and when the server starts tasks on machines (`wvlet.lang.server.job.TaskPlacement`).
A task asks for CPUs and memory, may need its machine alone, and names the machines it may run on.
A machine can set some of its CPUs apart for benchmarks (its benchmark cores). A task that asks for
them gets all of them, at most one has them at a time, and the others share the remaining CPUs.

Tasks wait in one line. One that can't start yet holds a machine: no younger task starts there, so
the machine drains until the older one fits. Without this, a stream of small tasks would keep a
benchmark, which needs the machine alone, waiting forever.

One that needs a machine alone lets others pass for a while, so that those that wait run together
before it: tasks that can share, once such a task has each machine they can use. One that can still
run elsewhere would only make it wait. The time starts when the first one passes it, and once it is
over, nothing younger starts there.

A pool is a machine of another kind: the server starts a process (a querier) there for each task, as
large as the pool says. Its tasks share nothing, and only the number of queriers is limited.
-/

namespace Wvlet.JobQueue.Placement

structure Machine where
  cpus : Nat
  memory : Nat
  /-- Of the CPUs, those that a benchmark can have for itself. 0 for none -/
  benchCores : Nat := 0
  /-- For a pool, how many queriers it may have at a time, each with `cpus` and `memory`. 0 for a machine -/
  queriers : Nat := 0
  deriving Repr

/-- The machines by number, and those whose runner answers now. -/
structure Fleet where
  machine : Nat → Machine
  live : Nat → Bool
  now : Nat := 0
  /-- How long a task that needs its machine alone lets others pass. 0 for never -/
  window : Nat := 0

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

/-- Waiting tasks, oldest first, those given to a machine, and when a task was first passed. -/
structure State where
  waiting : List Task
  running : List Placed
  passed : List (Nat × Nat) := []

def on (m : Nat) (running : List Placed) : List Task :=
  (running.filter (·.2 == m)).map (·.1)

/-- The CPUs that task `t` takes on machine `c`: a benchmark all benchmark cores, however few it needs. -/
def cpusOn (c : Machine) (t : Task) : Nat := if t.bench then c.benchCores else t.cpus

def cpusOf (c : Machine) (ts : List Task) : Nat := (ts.map (cpusOn c)).sum
def memoryOf (ts : List Task) : Nat := (ts.map (·.memory)).sum

/-- Whether tasks `ts` may share machine `c`. -/
def Shares (c : Machine) (ts : List Task) : Prop :=
  cpusOf c ts ≤ c.cpus ∧ memoryOf ts ≤ c.memory ∧ ((∃ t ∈ ts, t.alone = true) → ts.length ≤ 1) ∧
    (ts.filter (·.bench)).length ≤ 1

/-- Whether a querier of pool `c` can run task `t`. A pool promises no machine alone, and no cores. -/
def suitsPool (c : Machine) (t : Task) : Bool :=
  !t.alone && !t.bench && decide (t.cpus ≤ c.cpus) && decide (t.memory ≤ c.memory)

/-- Whether machine or pool `c` may have tasks `ts`. -/
def Fits (c : Machine) (ts : List Task) : Prop :=
  if 0 < c.queriers then ts.length ≤ c.queriers ∧ ∀ t ∈ ts, suitsPool c t = true else Shares c ts

/-- Whether machine `m` takes task `t` beside what it runs. -/
def hasRoom (f : Fleet) (running : List Placed) (t : Task) (m : Nat) : Bool :=
  let here := on m running
  if 0 < (f.machine m).queriers then
    suitsPool (f.machine m) t && decide (here.length < (f.machine m).queriers)
  else
  (here.isEmpty || (!t.alone && here.all (!·.alone))) &&
    decide (cpusOf (f.machine m) here + cpusOn (f.machine m) t ≤ (f.machine m).cpus) &&
    decide (memoryOf here + t.memory ≤ (f.machine m).memory) &&
    (!t.bench || here.all (!·.bench))

/-- Whether task `t` fits on machine `c` when nothing else runs there. -/
def suits (c : Machine) (t : Task) : Bool :=
  if 0 < c.queriers then suitsPool c t else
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

/-- Whether task `t` lets others pass now. -/
def yields (f : Fleet) (passed : List (Nat × Nat)) (t : Task) : Bool :=
  t.alone && match passed.lookup t.id with
    | none => decide (0 < f.window)
    | some since => decide (f.now < since + f.window)

/--
Whether a task that needs machine `m` alone has it: one runs there, or waits for it. `over` has those
that wait and let others pass, by machine, and `taken` the machines of those that let no one pass.
-/
def aloneHas (running : List Placed) (taken : List Nat) (over : List (Nat × Nat)) (m : Nat) : Bool :=
  over.any (·.2 == m) || taken.contains m || (on m running).any (·.alone)

/-- Whether task `t` may pass others: it shares, and has no machine left that it could wait for. -/
def mayPass (f : Fleet) (running : List Placed) (t : Task) (taken : List Nat)
    (over : List (Nat × Nat)) : Bool :=
  !t.alone && (candidates f t []).all (aloneHas running taken over)

/-- The machines where task `t` may start. -/
def free (f : Fleet) (running : List Placed) (t : Task) (held taken : List Nat)
    (over : List (Nat × Nat)) : List Nat :=
  (candidates f t held).filter fun m => mayPass f running t taken over || !over.any (·.2 == m)

/--
The next task to start, its machine, and the tasks it passes. `later` is the first one that could
start, but lets others pass: it starts if none does.
-/
def pickFrom (f : Fleet) (passed : List (Nat × Nat)) (running : List Placed) :
    List Task → List Nat → List Nat → List (Nat × Nat) → Option Placed → Option (Placed × List Nat)
  | [], _, _, _, later => later.map (·, [])
  | t :: ts, held, taken, over, later =>
    let start := least running ((free f running t held taken over).filter (hasRoom f running t))
    if yields f passed t then
      match start with
      | some m => pickFrom f passed running ts held taken ((t.id, m) :: over) (later <|> some (t, m))
      | none =>
        match least running (candidates f t held) with
        | some h => pickFrom f passed running ts held taken ((t.id, h) :: over) later
        | none => pickFrom f passed running ts held taken over later
    else
      match start with
      | some m => some ((t, m), (over.filter (·.2 == m)).map (·.1))
      | none =>
        match least running (if t.alone then candidates f t held else free f running t held taken over) with
        | some h => pickFrom f passed running ts (h :: held) (if t.alone then h :: taken else taken) over later
        | none => pickFrom f passed running ts held taken over later

def pick (f : Fleet) (s : State) : Option (Placed × List Nat) :=
  pickFrom f s.passed s.running s.waiting [] [] [] none

/-! ## The operations -/

def submit (t : Task) (s : State) : State := { s with waiting := s.waiting ++ [t] }

def startNext (f : Fleet) (s : State) : Option (Placed × State) :=
  (pick f s).map fun (p, over) =>
    (p, { waiting := s.waiting.filter (·.id != p.1.id), running := p :: s.running,
          passed := s.passed ++ (over.filter fun i => (s.passed.lookup i).isNone).map (·, f.now) })

/-- Drops a waiting task, or frees the machine of one that ended. -/
def remove (id : Nat) (s : State) : State :=
  { waiting := s.waiting.filter (·.id != id), running := s.running.filter (·.1.id != id),
    passed := s.passed.filter (·.1 != id) }

/--
Puts a task back in its place in the line: its runner was lost before it started, or it needs the
machine alone, a program outside the queue has it, and others can pass.
-/
def giveBack (id : Nat) (s : State) : State :=
  match s.running.find? (·.1.id == id) with
  | none => s
  | some (t, _) =>
    { s with
      waiting := s.waiting.filter (·.id < id) ++ t :: s.waiting.filter (id < ·.id),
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

theorem mem_candidates {f : Fleet} {t : Task} {held : List Nat} {m : Nat} :
    m ∈ candidates f t held ↔
      m ∈ t.machines ∧ f.live m = true ∧ suits (f.machine m) t = true ∧ m ∉ held := by
  simp [candidates, and_assoc]

theorem free_sub {f : Fleet} {running : List Placed} {t : Task} {held taken : List Nat}
    {over : List (Nat × Nat)} {m : Nat}
    (h : m ∈ free f running t held taken over) : m ∈ candidates f t held := (List.mem_filter.mp h).1

theorem start_spec {f : Fleet} {running : List Placed} {t : Task} {held taken : List Nat}
    {over : List (Nat × Nat)} {m : Nat}
    (h : least running ((free f running t held taken over).filter (hasRoom f running t)) = some m) :
    m ∈ free f running t held taken over ∧ hasRoom f running t m = true :=
  List.mem_filter.mp (least_spec _ _ _ h).1

/--
Who passes another task has no other place to go: a task that starts where an older one lets others
pass can share, and each machine it can use now is one that such a task has.
-/
theorem passes_only_when_blocked {f : Fleet} {running : List Placed} {t : Task}
    {held taken : List Nat} {over : List (Nat × Nat)} {i m : Nat}
    (h : m ∈ free f running t held taken over) (ho : (i, m) ∈ over) :
    t.alone = false ∧ ∀ x ∈ candidates f t [], aloneHas running taken over x = true := by
  have ha : over.any (·.2 == m) = true := List.any_eq_true.mpr ⟨_, ho, by simp⟩
  have := (List.mem_filter.mp h).2
  simpa [ha, mayPass] using this

/-- What holds for a task and its machine when it starts. -/
def Startable (f : Fleet) (running : List Placed) (held : List Nat) (p : Placed) : Prop :=
  p.2 ∈ p.1.machines ∧ f.live p.2 = true ∧ hasRoom f running p.1 p.2 = true ∧ p.2 ∉ held

theorem startable {f : Fleet} {running : List Placed} {t : Task} {held taken : List Nat}
    {over : List (Nat × Nat)} {m : Nat}
    (h : least running ((free f running t held taken over).filter (hasRoom f running t)) = some m) :
    Startable f running held (t, m) := by
  obtain ⟨h1, h2⟩ := start_spec h
  obtain ⟨a, b, _, d⟩ := mem_candidates.mp (free_sub h1)
  exact ⟨a, b, h2, d⟩

theorem Startable.weaken {f : Fleet} {running : List Placed} {held held' : List Nat} {p : Placed}
    (hs : ∀ m ∈ held, m ∈ held') (h : Startable f running held' p) : Startable f running held p :=
  ⟨h.1, h.2.1, h.2.2.1, fun hc => h.2.2.2 (hs _ hc)⟩

/-- A task starts only on a live machine it names, that has room and that no older task holds. -/
theorem pickFrom_spec {f : Fleet} {passed : List (Nat × Nat)} {running : List Placed} :
    ∀ {ts : List Task} {held taken : List Nat} {over : List (Nat × Nat)} {later : Option Placed}
      {p : Placed} {ids : List Nat} (base : List Nat), (∀ m ∈ base, m ∈ held) →
      (∀ q, later = some q → Startable f running base q) →
      pickFrom f passed running ts held taken over later = some (p, ids) → Startable f running base p := by
  intro ts
  induction ts with
  | nil =>
    intro held taken over later p ids base _ hl h
    cases later with
    | none => simp [pickFrom] at h
    | some q => simp [pickFrom] at h; exact hl p (by rw [h.1])
  | cons a as ih =>
    intro held taken over later p ids base hb hl h
    simp only [pickFrom] at h
    split at h
    next =>
      split at h
      next m hm =>
        refine ih base hb (fun q hq => ?_) h
        cases later with
        | some x => exact hl q (by simpa using hq)
        | none => simp at hq; subst hq; exact (startable hm).weaken hb
      next =>
        split at h
        next => exact ih base hb hl h
        next => exact ih base hb hl h
    next =>
      split at h
      next m hm =>
        injection h with h; injection h with h1 h2; subst h1
        exact (startable hm).weaken hb
      next =>
        split at h
        next => exact ih base (fun m hm => List.mem_cons_of_mem _ (hb m hm)) hl h
        next => exact ih base hb hl h

/-- Once a task could start, one does. -/
theorem pickFrom_isSome {f : Fleet} {passed : List (Nat × Nat)} {running : List Placed} :
    ∀ {ts : List Task} {held taken : List Nat} {over : List (Nat × Nat)} {later : Option Placed},
      later.isSome = true → (pickFrom f passed running ts held taken over later).isSome = true := by
  intro ts
  induction ts with
  | nil => intro held taken over later h; simpa [pickFrom] using h
  | cons a as ih =>
    intro held taken over later h
    simp only [pickFrom]
    split
    next =>
      split
      next => exact ih (by cases later <;> simp_all)
      next => split <;> exact ih h
    next =>
      split
      next => rfl
      next => split <;> exact ih h

/--
Who passes is counted: a task that starts beside others on a machine where an older one lets others
pass has that one in its list, so the time of the older one runs from then on.
-/
theorem pickFrom_counts {f : Fleet} {passed : List (Nat × Nat)} {running : List Placed} :
    ∀ {ts : List Task} {held taken : List Nat} {over : List (Nat × Nat)} {later : Option Placed}
      {p : Placed} {ids : List Nat}, (∀ q, later = some q → q.1.alone = true) →
      pickFrom f passed running ts held taken over later = some (p, ids) → p.1.alone = false →
      ∀ i, (i, p.2) ∈ over → i ∈ ids := by
  intro ts
  induction ts with
  | nil =>
    intro held taken over later p ids hl h ha
    cases later with
    | none => simp [pickFrom] at h
    | some q =>
      simp [pickFrom] at h
      have := hl q rfl
      rw [h.1, ha] at this; cases this
  | cons a as ih =>
    intro held taken over later p ids hl h ha i hi
    simp only [pickFrom] at h
    split at h
    next hy =>
      have haa : a.alone = true := by
        simp only [yields, Bool.and_eq_true] at hy; exact hy.1
      split at h
      next m _ =>
        refine ih (fun q hq => ?_) h ha i (List.mem_cons_of_mem _ hi)
        cases later with
        | some x => exact hl q (by simpa using hq)
        | none => simp at hq; subst hq; exact haa
      next =>
        split at h
        next => exact ih hl h ha i (List.mem_cons_of_mem _ hi)
        next => exact ih hl h ha i hi
    next =>
      split at h
      next m _ =>
        injection h with h; injection h with h1 h2; subst h1; subst h2
        exact List.mem_map.mpr ⟨(i, m), List.mem_filter.mpr ⟨hi, by simp⟩, rfl⟩
      next =>
        split at h
        next => exact ih hl h ha i hi
        next => exact ih hl h ha i hi

/-- A task lets no one pass once its time is over. -/
theorem yields_ends {f : Fleet} {passed : List (Nat × Nat)} {t : Task} {since : Nat}
    (h : passed.lookup t.id = some since) (ho : since + f.window ≤ f.now) :
    yields f passed t = false := by
  simp [yields, h]; intro _; omega

/-- What was counted stays: a later start doesn't give a waiting task more time. -/
theorem passed_stays {f : Fleet} {s s' : State} {p : Placed} {i since : Nat}
    (h : startNext f s = some (p, s')) (hi : s.passed.lookup i = some since) :
    s'.passed.lookup i = some since := by
  simp only [startNext, Option.map_eq_some_iff] at h
  obtain ⟨x, _, hx⟩ := h
  injection hx with _ hx
  rw [← hx]
  simp [List.lookup_append, hi]

/-- Older tasks that let no one pass keep their machines: nothing younger starts there. -/
theorem no_overtaking {f : Fleet} {passed : List (Nat × Nat)} {running : List Placed}
    {ts : List Task} {t : Task} {h : Nat} {p : Placed} {ids : List Nat}
    (hy : yields f passed t = false)
    (hw : pickFrom f passed running [t] [] [] [] none = none)
    (hh : least running (candidates f t []) = some h)
    (hp : pickFrom f passed running (t :: ts) [] [] [] none = some (p, ids)) : p.2 ≠ h := by
  have hf : free f running t [] [] [] = candidates f t [] := by simp [free]
  simp only [pickFrom, hy, hf, Bool.false_eq_true, ite_false, ite_self, hh] at hw hp
  split at hw
  next => cases hw
  next hn =>
    simp only [hn] at hp
    have := pickFrom_spec [h] (fun m hm => hm) (fun q hq => by cases hq) hp
    intro hc; exact this.2.2.2 (by simp [hc])

theorem hasRoom_idle {f : Fleet} {running : List Placed} {t : Task} {m : Nat}
    (hc : m ∈ candidates f t []) (hi : load running m = 0) : hasRoom f running t m = true := by
  have he : on m running = [] := List.eq_nil_of_length_eq_zero hi
  by_cases hp : 0 < (f.machine m).queriers
  · simp only [candidates, suits, hp, ite_true, List.mem_filter, Bool.and_eq_true] at hc
    simp [hasRoom, he, hp, hc.2.1.2]
  · simp only [candidates, suits, hp, ite_false, List.mem_filter, Bool.and_eq_true,
      decide_eq_true_eq] at hc
    simp [hasRoom, he, hp, cpusOf, memoryOf, hc.2.1.2.1.1, hc.2.1.2.1.2]

theorem oldest_has_room {f : Fleet} {running : List Placed} {t : Task} {h : Nat}
    (hh : least running (candidates f t []) = some h) (hi : load running h = 0) :
    ∃ m, least running ((free f running t [] [] []).filter (hasRoom f running t)) = some m := by
  have hr := hasRoom_idle (least_spec _ _ _ hh).1 hi
  have hf : free f running t [] [] [] = candidates f t [] := by simp [free]
  rw [hf]
  cases hn : least running ((candidates f t []).filter (hasRoom f running t)) with
  | some m => exact ⟨m, rfl⟩
  | none =>
    rw [least_none] at hn
    have := List.mem_filter.mpr ⟨(least_spec _ _ _ hh).1, hr⟩
    rw [hn] at this; simp at this

/-- The oldest task starts as soon as the machine it holds runs nothing, once it lets no one pass. -/
theorem oldest_starts {f : Fleet} {passed : List (Nat × Nat)} {running : List Placed} {t : Task}
    {ts : List Task} {h : Nat} (hy : yields f passed t = false)
    (hh : least running (candidates f t []) = some h) (hi : load running h = 0) :
    ∃ m, pickFrom f passed running (t :: ts) [] [] [] none = some ((t, m), []) := by
  obtain ⟨m, hm⟩ := oldest_has_room hh hi
  exact ⟨m, by simp [pickFrom, hy, hm]⟩

/-- While it lets others pass, its machine doesn't stay idle: it starts there, or another task does. -/
theorem never_idle {f : Fleet} {passed : List (Nat × Nat)} {running : List Placed} {t : Task}
    {ts : List Task} {h : Nat}
    (hh : least running (candidates f t []) = some h) (hi : load running h = 0) :
    (pickFrom f passed running (t :: ts) [] [] [] none).isSome = true := by
  obtain ⟨m, hm⟩ := oldest_has_room hh hi
  simp only [pickFrom, hm]
  split
  · exact pickFrom_isSome rfl
  · rfl

theorem load_cons (p : Placed) (running : List Placed) (m : Nat) :
    load (p :: running) m = load running m + if p.2 = m then 1 else 0 := by
  by_cases h : p.2 = m <;> simp [load, on, h]

/--
While the oldest task waits and lets no one pass, the machine it holds only drains: a start puts
nothing there, so the least loaded machine it could take never gets busier. With `oldest_starts`, it
starts after the tasks that machine runs now have ended, whatever is submitted meanwhile.
-/
theorem oldest_drains {f : Fleet} {passed : List (Nat × Nat)} {running : List Placed} {t : Task}
    {ts : List Task} {p : Placed} {ids : List Nat} {h h' : Nat} (hy : yields f passed t = false)
    (hw : pickFrom f passed running [t] [] [] [] none = none)
    (hp : pickFrom f passed running (t :: ts) [] [] [] none = some (p, ids))
    (hh : least running (candidates f t []) = some h)
    (hh' : least (p :: running) (candidates f t []) = some h') :
    load (p :: running) h' ≤ load running h := by
  have hne : p.2 ≠ h := no_overtaking hy hw hh hp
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
  | start (live : Nat → Bool) (now : Nat)
  | remove (id : Nat)
  | giveBack (id : Nat)
  | allow (id : Nat) (machines : List Nat)

def Event.apply (machine : Nat → Machine) (window : Nat) : Event → State → State
  | .submit t, s => Placement.submit t s
  | .start live now, s => ((startNext ⟨machine, live, now, window⟩ s).map (·.2)).getD s
  | .remove id, s => Placement.remove id s
  | .giveBack id, s => Placement.giveBack id s
  | .allow id ms, s => Placement.allow id ms s

inductive Reachable (machine : Nat → Machine) (window : Nat) : State → Prop where
  | init : Reachable machine window ⟨[], [], []⟩
  | step {s : State} (e : Event) :
    Reachable machine window s → Reachable machine window (e.apply machine window s)

private theorem sum_sublist {as bs : List Nat} (h : as.Sublist bs) : as.sum ≤ bs.sum := by
  induction h with
  | slnil => simp
  | cons _ _ ih => simp; omega
  | cons_cons _ _ ih => simp; omega

theorem Shares.sublist {c : Machine} {as bs : List Task} (h : as.Sublist bs) (hf : Shares c bs) :
    Shares c as := by
  refine ⟨Nat.le_trans (sum_sublist (h.map _)) hf.1,
    Nat.le_trans (sum_sublist (h.map _)) hf.2.1, fun ⟨t, ht, ha⟩ => ?_,
    Nat.le_trans (h.filter _).length_le hf.2.2.2⟩
  exact Nat.le_trans h.length_le (hf.2.2.1 ⟨t, h.subset ht, ha⟩)

theorem Fits.sublist {c : Machine} {as bs : List Task} (h : as.Sublist bs) (hf : Fits c bs) :
    Fits c as := by
  unfold Fits at *
  split
  next hp =>
    rw [ite_eq_left hp] at hf
    exact ⟨Nat.le_trans h.length_le hf.1, fun t ht => hf.2 t (h.subset ht)⟩
  next hp => rw [ite_eq_right hp] at hf; exact hf.sublist h

theorem Shares.add {f : Fleet} {running : List Placed} {t : Task} {m : Nat}
    (hp : ¬ 0 < (f.machine m).queriers)
    (hf : Shares (f.machine m) (on m running)) (h : hasRoom f running t m = true) :
    Shares (f.machine m) (t :: on m running) := by
  simp only [hasRoom, hp, ite_false, Bool.and_eq_true, Bool.or_eq_true, decide_eq_true_eq] at h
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

theorem Fits.add {f : Fleet} {running : List Placed} {t : Task} {m : Nat}
    (hf : Fits (f.machine m) (on m running)) (h : hasRoom f running t m = true) :
    Fits (f.machine m) (t :: on m running) := by
  unfold Fits at *
  split
  next hp =>
    rw [ite_eq_left hp] at hf
    simp only [hasRoom, hp, ite_true, Bool.and_eq_true, decide_eq_true_eq] at h
    refine ⟨by simp only [List.length_cons]; omega, fun x hx => ?_⟩
    rcases List.mem_cons.mp hx with rfl | hx
    · exact h.1
    · exact hf.2 x hx
  next hp => rw [ite_eq_right hp] at hf; exact Shares.add hp hf h

theorem fits_filter {c : Machine} {running : List Placed} {m : Nat} (q : Placed → Bool)
    (h : Fits c (on m running)) : Fits c (on m (running.filter q)) :=
  h.sublist ((List.filter_sublist.filter _).map _)

/--
Under any interleaving, the tasks of a machine stay within its CPUs and memory, and a task that
needs the machine alone never shares it. At most one has the benchmark cores. A pool never has more
queriers than it may, and each task fits in one.
-/
theorem always_fits {machine : Nat → Machine} {window : Nat} {s : State}
    (h : Reachable machine window s) (m : Nat) :
    Fits (machine m) (on m s.running) := by
  induction h with
  | init => simp [Fits, Shares, on, cpusOf, memoryOf]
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
    | start live now =>
      simp only [Event.apply, startNext, pick]
      cases hp : pickFrom ⟨machine, live, now, window⟩ _ _ _ [] [] [] none with
      | none => simpa using ih
      | some p =>
        obtain ⟨⟨t, k⟩, ids⟩ := p
        have hr := (pickFrom_spec [] (by simp) (fun q hq => by cases hq) hp).2.2.1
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
theorem beside_bench {machine : Nat → Machine} {window : Nat} {s : State}
    (h : Reachable machine window s) {m : Nat}
    {t : Task} (ht : t ∈ on m s.running) (hb : t.bench = true) :
    (((on m s.running).filter (!·.bench)).map (·.cpus)).sum + (machine m).benchCores ≤
      (machine m).cpus := by
  have hf := always_fits h m
  have hs : Shares (machine m) (on m s.running) := by
    unfold Fits at hf
    split at hf
    next =>
      have := hf.2 t ht
      simp [suitsPool, hb] at this
    next => exact hf
  have hc := hs.1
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
