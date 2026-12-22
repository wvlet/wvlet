/-
Licensed under the Apache License, Version 2.0.

Coordinator recovery under `durable` (`design/distributed.md`, Coordinator recovery): one consumer
stage of `tasks` tasks whose coordinator may crash and restart at any time, while workers keep
running the attempts they leased (zombies), writing their output and committing.

- The object store holds what survives a crash: the epochs claimed by coordinators, the stage's
  re-planning decision (which buckets each task reads), the commit markers, and each attempt's
  output under its own prefix. The coordinator's memory (its epoch, attempt counter, and the
  decision it plans with) is lost in a crash.
- A coordinator that boots claims the next epoch and reads the recorded decision. Attempt ids are
  (epoch, number), so a new coordinator never hands out the prefix of an attempt an old one
  started. A decision is recorded with `putIfAbsent` before any task runs under it.
- A worker writes its attempt's output, then commits with `putIfAbsent` on the task's marker.
- A sweep deletes the output of attempts whose task committed another attempt.
- `finish` reads each task's committed output, in task order.

Under decision `d`, task `t` reads `Config.reads d t`; the decisions assign buckets differently,
so a result that mixes two decisions reads some bucket twice.

- `committed_readable`: a committed attempt's output stays in the store, whatever restarts,
  sweeps, losses, and zombie writes happen.
- `result_exact`: the result is every task's output under the one recorded decision, the same
  rows as a run without a restart.
- `marker_stable`: a task's committed attempt never changes.
- `Necessity`: a coordinator that decides again after a restart, attempt ids without the epoch,
  and a sweep of uncommitted tasks' attempts each change the result.
-/
import WvletFormal.Exchange.Safety

namespace Wvlet.Exchange.Recovery

open Wvlet.Exchange (update mem_update)

/-- The shipping rules are all on; each flag off is a broken variant for `Necessity`. -/
structure Config where
  tasks : Nat
  /-- Attempt ids carry the coordinator's epoch. -/
  epochIds : Bool := true
  /-- A booting coordinator reads the recorded decision, and records one with `putIfAbsent`. -/
  keepDecision : Bool := true
  /-- A sweep keeps every attempt of a task that hasn't committed. -/
  guardedSweep : Bool := true
  deriving DecidableEq, Repr

/-- The buckets task `t` reads under decision `d`. -/
def Config.reads (c : Config) (d t : Nat) : List Nat :=
  if d = 0 then [2 * t, 2 * t + 1] else [t, t + c.tasks]

/-- The rows of a run without a restart under decision `d`: every task's buckets, in order. -/
def Config.expected (c : Config) (d : Nat) : List Nat := (List.range c.tasks).flatMap (c.reads d)

/-- An attempt id: (coordinator epoch, attempt number). -/
abbrev AttemptId := Nat × Nat

structure Run where
  task : Nat
  id : AttemptId
  decision : Nat
  alive : Bool
  wrote : Bool
  /-- What the attempt's prefix in the store holds: nothing before its write or after a sweep. -/
  out : Option (List Nat)
  deriving DecidableEq, Repr

structure Sys where
  /-- Store: the epochs claimed so far. -/
  epochs : Nat
  /-- Store: the recorded decision. -/
  decision : Option Nat
  /-- Store: the commit markers, (task, attempt), in commit order. -/
  markers : List (Nat × AttemptId)
  /-- Coordinator: whether one is running, its epoch, attempt counter, and planned decision. -/
  up : Bool
  epoch : Nat
  counter : Nat
  known : Option Nat
  /-- Workers: every attempt ever started. -/
  runs : List Run
  /-- The rows `finish` read. -/
  result : Option (List Nat)
  deriving DecidableEq, Repr

def Sys.init : Sys := ⟨0, none, [], false, 0, 0, none, [], none⟩

/-- What the first marker of task `t` holds: the committed attempt. -/
def markerOf {α : Type} : List (Nat × α) → Nat → Option α
  | [], _ => none
  | p :: ps, t => if p.1 = t then some p.2 else markerOf ps t

def Sys.marker (s : Sys) (t : Nat) : Option AttemptId := markerOf s.markers t

/-- What reading the prefix of attempt `i` of task `t` returns: every run's output written there. -/
def Sys.readPrefix (s : Sys) (t : Nat) (i : AttemptId) : List Nat :=
  (s.runs.filter fun r => r.task == t && r.id == i).flatMap fun r => r.out.getD []

/-- Whether a sweep keeps run `r`'s output. -/
def Sys.keeps (c : Config) (s : Sys) (r : Run) : Bool :=
  match s.marker r.task with
  | none => c.guardedSweep
  | some i => i == r.id

def Sys.read (s : Sys) (c : Config) : List Nat :=
  (List.range c.tasks).flatMap fun t =>
    match s.marker t with
    | some i => s.readPrefix t i
    | none => []

inductive Event where
  /-- A coordinator starts: it claims the next epoch and reads the recorded decision. -/
  | boot
  /-- The coordinator crashes; workers keep running their attempts. -/
  | crash
  /-- The coordinator re-plans the stage with decision `d` (a no-op when one is recorded). -/
  | decide (d : Nat)
  /-- The coordinator leases a new attempt of task `t`, which hasn't committed. -/
  | start (t : Nat)
  /-- Attempt `r` writes its output under its prefix. -/
  | write (r : Nat)
  /-- Attempt `r` commits with `putIfAbsent`; accepted when it won (or had won). -/
  | commit (r : Nat)
  /-- The worker running attempt `r` is lost. -/
  | lose (r : Nat)
  /-- The coordinator deletes abandoned attempts' output. -/
  | sweep
  /-- Every task committed: the coordinator reads the result. -/
  | finish
  deriving DecidableEq, Repr

/-- Apply an event: whether it was accepted, and the state after it. -/
def Event.apply (c : Config) (e : Event) (s : Sys) : Bool × Sys :=
  match e with
  | .boot =>
    if s.up then (false, s)
    else
      (true, { s with epochs := s.epochs + 1, up := true, epoch := s.epochs, counter := 0,
                      known := if c.keepDecision then s.decision else none })
  | .crash => if s.up then (true, { s with up := false, known := none }) else (false, s)
  | .decide d =>
    if s.up ∧ s.known = none then
      let d' := if c.keepDecision then s.decision.getD d else d
      (true, { s with decision := some d', known := some d' })
    else (false, s)
  | .start t =>
    if s.up ∧ t < c.tasks ∧ s.marker t = none then
      match s.known with
      | some d =>
        let id := (if c.epochIds then s.epoch else 0, s.counter)
        (true, { s with runs := s.runs ++ [⟨t, id, d, true, false, none⟩], counter := s.counter + 1 })
      | none => (false, s)
    else (false, s)
  | .write r =>
    match s.runs[r]? with
    | some x =>
      if x.alive ∧ x.wrote = false then
        (true, { s with runs := update s.runs r fun y =>
                   { y with wrote := true, out := some (c.reads y.decision y.task) } })
      else (false, s)
    | none => (false, s)
  | .commit r =>
    match s.runs[r]? with
    | some x =>
      if x.alive ∧ x.wrote then
        match s.marker x.task with
        | none => (true, { s with markers := s.markers ++ [(x.task, x.id)] })
        | some i => (i == x.id, s)
      else (false, s)
    | none => (false, s)
  | .lose r =>
    if r < s.runs.length then
      (true, { s with runs := update s.runs r fun y => { y with alive := false } })
    else (false, s)
  | .sweep =>
    if s.up then
      (true, { s with runs := s.runs.map fun r => if s.keeps c r then r else { r with out := none } })
    else (false, s)
  | .finish =>
    if s.up ∧ s.result = none ∧ (List.range c.tasks).all (fun t => (s.marker t).isSome) then
      (true, { s with result := some (s.read c) })
    else (false, s)

def Event.step (c : Config) (e : Event) (s : Sys) : Sys := (e.apply c s).2

def run (c : Config) (events : List Event) : Sys := events.foldl (fun s e => e.step c s) Sys.init

inductive Reachable (c : Config) : Sys → Prop where
  | init : Reachable c Sys.init
  | step {s : Sys} (e : Event) : Reachable c s → Reachable c (e.step c s)

/-- The shipping configuration. -/
def Config.Shipping (c : Config) : Prop :=
  c.epochIds = true ∧ c.keepDecision = true ∧ c.guardedSweep = true

/-! ## Lemmas -/

theorem markerOf_append_none {α : Type} (l : List (Nat × α)) (t u : Nat) (i : α)
    (h : markerOf l t = none) :
    markerOf (l ++ [(t, i)]) u = if u = t then some i else markerOf l u := by
  induction l with
  | nil =>
    by_cases hu : u = t
    · simp [markerOf, hu]
    · have : ¬t = u := fun e => hu e.symm
      simp [markerOf, hu, this]
  | cons p ps ih =>
    simp only [markerOf] at h
    by_cases hp : p.1 = t
    · simp [hp] at h
    · simp only [hp, ite_false] at h
      by_cases hpu : p.1 = u
      · have : u ≠ t := fun e => hp (hpu.trans e)
        simp [markerOf, hpu, this]
      · simp only [List.cons_append, markerOf, hpu, ite_false]
        exact ih h

theorem markerOf_append_some {α : Type} (l : List (Nat × α)) (t u : Nat) (i j : α)
    (h : markerOf l u = some j) : markerOf (l ++ [(t, i)]) u = some j := by
  induction l with
  | nil => simp [markerOf] at h
  | cons p ps ih =>
    simp only [List.cons_append, markerOf] at h ⊢
    split
    · next hp => simpa [hp] using h
    · next hp => simp only [hp, ite_false] at h; exact ih h

theorem mem_update_image {α : Type} (l : List α) (i : Nat) (f : α → α) (x : α) (h : x ∈ l) :
    x ∈ update l i f ∨ f x ∈ update l i f := by
  induction l generalizing i with
  | nil => simp at h
  | cons y ys ih =>
    cases i with
    | zero =>
      simp only [update, List.mem_cons] at h ⊢
      rcases h with h | h
      · exact .inr (.inl (h ▸ rfl))
      · exact .inl (.inr h)
    | succ i =>
      simp only [update, List.mem_cons] at h ⊢
      rcases h with h | h
      · exact .inl (.inl h)
      · rcases ih i h with h | h
        · exact .inl (.inr h)
        · exact .inr (.inr h)

theorem map_update {α β : Type} (l : List α) (i : Nat) (f : α → α) (g : α → β)
    (h : ∀ x, g (f x) = g x) : (update l i f).map g = l.map g := by
  induction l generalizing i with
  | nil => rfl
  | cons y ys ih => cases i <;> simp [update, h, ih]

/-- With unique ids, a prefix holds only its own run's output. -/
theorem readPrefix_unique (l : List Run) (hnd : (l.map Run.id).Nodup) (r : Run) (hr : r ∈ l) :
    ((l.filter fun x => x.task == r.task && x.id == r.id).flatMap fun x => x.out.getD []) =
      r.out.getD [] := by
  induction l with
  | nil => simp at hr
  | cons a l ih =>
    simp only [List.map_cons, List.nodup_cons, List.mem_map] at hnd
    obtain ⟨ha, hl⟩ := hnd
    rcases List.mem_cons.mp hr with h | h
    · subst h
      have : (l.filter fun x => x.task == r.task && x.id == r.id) = [] := by
        rw [List.filter_eq_nil_iff]
        intro x hx
        have : x.id ≠ r.id := fun e => ha ⟨x, hx, e⟩
        simp [this]
      simp [this]
    · have hne : a.id ≠ r.id := fun e => ha ⟨r, h, e.symm⟩
      simp [hne, ih hl h]

/-! ## The invariant -/

structure Inv (c : Config) (s : Sys) : Prop where
  epoch_lt : ∀ r ∈ s.runs, r.id.1 < s.epochs
  counter : s.up = true → s.epoch + 1 = s.epochs ∧ ∀ r ∈ s.runs, r.id.1 = s.epoch → r.id.2 < s.counter
  nodup : (s.runs.map Run.id).Nodup
  decision : ∀ r ∈ s.runs, s.decision = some r.decision
  known : ∀ d, s.known = some d → s.decision = some d
  out : ∀ r ∈ s.runs, ∀ o, r.out = some o → o = c.reads r.decision r.task
  written : ∀ r ∈ s.runs, r.wrote = true → s.marker r.task = none → r.out.isSome
  marked : ∀ t i, s.marker t = some i → ∃ r ∈ s.runs, r.task = t ∧ r.id = i ∧ r.out.isSome
  /-- The rows are every task's output under the recorded decision (with none, there is no task). -/
  result : ∀ rows, s.result = some rows → ∀ d, s.decision = some d ∨ s.decision = none →
    rows = c.expected d

theorem Inv.init (c : Config) : Inv c Sys.init where
  epoch_lt := by simp [Sys.init]
  counter := by simp [Sys.init]
  nodup := by simp [Sys.init]
  decision := by simp [Sys.init]
  known := by simp [Sys.init]
  out := by simp [Sys.init]
  written := by simp [Sys.init]
  marked := by simp [Sys.init, Sys.marker, markerOf]
  result := by simp [Sys.init]

/-- The committed attempt of task `t` is read as its output under the recorded decision. -/
theorem Inv.readPrefix {c : Config} {s : Sys} (h : Inv c s) {t : Nat} {i : AttemptId}
    (hm : s.marker t = some i) : ∃ d, s.decision = some d ∧ s.readPrefix t i = c.reads d t := by
  obtain ⟨r, hr, ht, hi, ho⟩ := h.marked t i hm
  obtain ⟨o, hro⟩ := Option.isSome_iff_exists.mp ho
  refine ⟨r.decision, h.decision r hr, ?_⟩
  unfold Sys.readPrefix
  rw [← ht, ← hi, readPrefix_unique s.runs h.nodup r hr, hro, Option.getD_some, h.out r hr o hro]

/-- Runs updated by a function that keeps ids, tasks, and decisions, and keeps `out` and `wrote`
or sets them to the task's output. -/
theorem Inv.update {c : Config} {s : Sys} (h : Inv c s) (k : Nat) (f : Run → Run)
    (hid : ∀ x, (f x).id = x.id) (htask : ∀ x, (f x).task = x.task)
    (hdec : ∀ x, (f x).decision = x.decision)
    (hout : ∀ x, (f x).out = x.out ∨ (f x).out = some (c.reads x.decision x.task))
    (hwrote : ∀ x, (f x).wrote = true → x.wrote = true ∨ (f x).out.isSome) :
    Inv c { s with runs := update s.runs k f } where
  epoch_lt := by
    intro y hy
    rcases mem_update _ _ _ _ hy with hy | ⟨x, hx, rfl⟩
    · exact h.epoch_lt y hy
    · rw [hid]; exact h.epoch_lt x hx
  counter := by
    intro hu
    refine ⟨(h.counter hu).1, ?_⟩
    intro y hy
    rcases mem_update _ _ _ _ hy with hy | ⟨x, hx, rfl⟩
    · exact (h.counter hu).2 y hy
    · rw [hid]; exact (h.counter hu).2 x hx
  nodup := by simp only; rw [map_update _ _ _ _ hid]; exact h.nodup
  decision := by
    intro y hy
    rcases mem_update _ _ _ _ hy with hy | ⟨x, hx, rfl⟩
    · exact h.decision y hy
    · rw [hdec]; exact h.decision x hx
  known := h.known
  out := by
    intro y hy o ho
    rcases mem_update _ _ _ _ hy with hy | ⟨x, hx, rfl⟩
    · exact h.out y hy o ho
    · rw [hdec, htask]
      rcases hout x with e | e
      · exact h.out x hx o (e ▸ ho)
      · rw [e] at ho; exact (Option.some.inj ho).symm
  written := by
    intro y hy hw hm
    rcases mem_update _ _ _ _ hy with hy | ⟨x, hx, rfl⟩
    · exact h.written y hy hw hm
    · rcases hwrote x hw with hw' | hs
      · rw [htask] at hm
        rcases hout x with e | e
        · rw [e]; exact h.written x hx hw' hm
        · rw [e]; rfl
      · exact hs
  marked := by
    intro t i hm
    obtain ⟨r, hr, ht, hi, ho⟩ := h.marked t i hm
    rcases mem_update_image s.runs k f r hr with hr' | hr'
    · exact ⟨r, hr', ht, hi, ho⟩
    · refine ⟨f r, hr', (htask r).trans ht, (hid r).trans hi, ?_⟩
      rcases hout r with e | e
      · rw [e]; exact ho
      · rw [e]; rfl
  result := h.result

theorem flatMap_congr_mem {α β : Type} (l : List α) (f g : α → List β)
    (h : ∀ x ∈ l, f x = g x) : l.flatMap f = l.flatMap g := by
  induction l with
  | nil => rfl
  | cons a l ih =>
    simp only [List.flatMap_cons]
    rw [h a (List.mem_cons_self ..), ih fun x hx => h x (List.mem_cons_of_mem _ hx)]

/-- What a sweep leaves of run `r`. -/
def Sys.swept (c : Config) (s : Sys) (r : Run) : Run := if s.keeps c r then r else { r with out := none }

theorem swept_id (c : Config) (s : Sys) (r : Run) : (s.swept c r).id = r.id := by
  unfold Sys.swept; split <;> rfl
theorem swept_task (c : Config) (s : Sys) (r : Run) : (s.swept c r).task = r.task := by
  unfold Sys.swept; split <;> rfl
theorem swept_decision (c : Config) (s : Sys) (r : Run) : (s.swept c r).decision = r.decision := by
  unfold Sys.swept; split <;> rfl
theorem swept_wrote (c : Config) (s : Sys) (r : Run) : (s.swept c r).wrote = r.wrote := by
  unfold Sys.swept; split <;> rfl
theorem swept_out (c : Config) (s : Sys) (r : Run) :
    (s.swept c r).out = r.out ∨ (s.swept c r).out = none := by
  unfold Sys.swept; split
  · exact .inl rfl
  · exact .inr rfl
theorem swept_keep (c : Config) (s : Sys) (r : Run) (h : s.keeps c r = true) : s.swept c r = r := by
  simp [Sys.swept, h]

theorem Inv.step {c : Config} (hc : c.Shipping) {s : Sys} (e : Event) (h : Inv c s) :
    Inv c (e.step c s) := by
  obtain ⟨hep, hkd, hgs⟩ := hc
  cases e with
  | boot =>
    simp only [Event.step, Event.apply]
    split
    · exact h
    · refine { h with epoch_lt := ?_, counter := ?_, known := ?_ }
      · intro r hr; exact Nat.lt_succ_of_lt (h.epoch_lt r hr)
      · intro _
        refine ⟨rfl, ?_⟩
        intro r hr he
        have := h.epoch_lt r hr
        simp only at he
        omega
      · intro d hd; simp only at hd; exact hd
  | crash =>
    simp only [Event.step, Event.apply]
    split
    · exact { h with counter := by simp, known := by simp }
    · exact h
  | decide d =>
    simp only [Event.step, Event.apply]
    split
    · cases hdc : s.decision with
      | some e =>
        refine { h with decision := ?_, known := ?_, result := ?_ }
        · intro r hr; have := h.decision r hr; simp only [hdc, Option.getD_some] at this ⊢
          exact this
        · intro d' hd'; simpa using hd'
        · intro rows hr d' hd'
          simp only [Option.getD_some, Option.some.injEq, reduceCtorEq, or_false] at hd'
          exact h.result rows hr d' (.inl (hd' ▸ hdc))
      | none =>
        refine { h with decision := ?_, known := ?_, result := ?_ }
        · intro r hr; have := h.decision r hr; rw [hdc] at this; cases this
        · intro d' hd'; simpa using hd'
        · intro rows hr d' _
          exact h.result rows hr d' (.inr hdc)
    · exact h
  | start t =>
    simp only [Event.step, Event.apply]
    split
    · next hc =>
      obtain ⟨hu, _, hm⟩ := hc
      split
      · next d hk =>
        have hd := h.known d hk
        have hc2 := h.counter hu
        exact {
          epoch_lt := by
            intro r hr
            rcases List.mem_append.mp hr with hr | hr
            · exact h.epoch_lt r hr
            · simp only [List.mem_singleton] at hr; subst hr; simp only; omega
          counter := by
            intro _
            refine ⟨hc2.1, ?_⟩
            intro r hr he
            rcases List.mem_append.mp hr with hr | hr
            · simp only at he ⊢; have := hc2.2 r hr he; omega
            · simp only [List.mem_singleton] at hr; subst hr; simp
          nodup := by
            simp only [List.map_append, List.map_cons, List.map_nil]
            rw [List.nodup_append]
            refine ⟨h.nodup, List.nodup_cons.mpr ⟨by simp, List.nodup_nil⟩, ?_⟩
            intro a ha b hb
            simp only [List.mem_singleton] at hb
            subst hb
            intro e
            obtain ⟨r, hr, rfl⟩ := List.mem_map.mp ha
            have := hc2.2 r hr (by rw [e])
            rw [e] at this
            simp at this
          decision := by
            intro r hr
            rcases List.mem_append.mp hr with hr | hr
            · exact h.decision r hr
            · simp only [List.mem_singleton] at hr; subst hr; exact hd
          known := h.known
          out := by
            intro r hr o ho
            rcases List.mem_append.mp hr with hr | hr
            · exact h.out r hr o ho
            · simp only [List.mem_singleton] at hr; subst hr; simp at ho
          written := by
            intro r hr hw hm'
            rcases List.mem_append.mp hr with hr | hr
            · exact h.written r hr hw hm'
            · simp only [List.mem_singleton] at hr; subst hr; simp at hw
          marked := by
            intro t' i hm'
            obtain ⟨r, hr, h1, h2, h3⟩ := h.marked t' i hm'
            exact ⟨r, List.mem_append_left _ hr, h1, h2, h3⟩
          result := h.result }
      · exact h
    · exact h
  | write r =>
    simp only [Event.step, Event.apply]
    split
    · split
      · exact h.update r _ (fun _ => rfl) (fun _ => rfl) (fun _ => rfl) (fun _ => .inr rfl)
          (fun _ _ => .inr rfl)
      · exact h
    · exact h
  | lose r =>
    simp only [Event.step, Event.apply]
    split
    · exact h.update r _ (fun _ => rfl) (fun _ => rfl) (fun _ => rfl) (fun _ => .inl rfl)
        (fun _ hw => .inl hw)
    · exact h
  | commit r =>
    simp only [Event.step, Event.apply]
    split
    · next x hx =>
      have hxm := List.mem_of_getElem? hx
      split
      · next hc =>
        split
        · next hm =>
          have hmk := fun u => markerOf_append_none s.markers x.task u x.id hm
          exact { h with
            written := by
              intro y hy hw hmy
              simp only [Sys.marker] at hmy
              rw [hmk] at hmy
              split at hmy
              · simp at hmy
              · exact h.written y hy hw hmy
            marked := by
              intro t i hmt
              simp only [Sys.marker] at hmt
              rw [hmk] at hmt
              split at hmt
              · next he =>
                simp only [Option.some.injEq] at hmt
                subst hmt; subst he
                exact ⟨x, hxm, rfl, rfl, h.written x hxm hc.2 hm⟩
              · exact h.marked t i hmt }
        · exact h
      · exact h
    · exact h
  | sweep =>
    simp only [Event.step, Event.apply]
    split
    · show Inv c { s with runs := s.runs.map (s.swept c) }
      exact {
        epoch_lt := by
          intro y hy
          obtain ⟨x, hx, rfl⟩ := List.mem_map.mp hy
          rw [swept_id]; exact h.epoch_lt x hx
        counter := by
          intro hu
          refine ⟨(h.counter hu).1, ?_⟩
          intro y hy
          obtain ⟨x, hx, rfl⟩ := List.mem_map.mp hy
          rw [swept_id]; exact (h.counter hu).2 x hx
        nodup := by
          simp only [List.map_map]
          have : (Run.id ∘ s.swept c) = Run.id := funext fun x => swept_id c s x
          rw [this]; exact h.nodup
        decision := by
          intro y hy
          obtain ⟨x, hx, rfl⟩ := List.mem_map.mp hy
          rw [swept_decision]; exact h.decision x hx
        known := h.known
        out := by
          intro y hy o ho
          obtain ⟨x, hx, rfl⟩ := List.mem_map.mp hy
          rw [swept_decision, swept_task]
          rcases swept_out c s x with e | e
          · exact h.out x hx o (e ▸ ho)
          · rw [e] at ho; cases ho
        written := by
          intro y hy hw hm
          obtain ⟨x, hx, rfl⟩ := List.mem_map.mp hy
          change s.marker (s.swept c x).task = none at hm
          rw [swept_task] at hm
          rw [swept_wrote] at hw
          have hk : s.keeps c x = true := by simp [Sys.keeps, hm, hgs]
          rw [swept_keep c s x hk]
          exact h.written x hx hw hm
        marked := by
          intro t i hm
          change s.marker t = some i at hm
          obtain ⟨r, hr, ht, hi, ho⟩ := h.marked t i hm
          have hk : s.keeps c r = true := by simp [Sys.keeps, ht, hm, hi]
          exact ⟨r, List.mem_map.mpr ⟨r, hr, swept_keep c s r hk⟩, ht, hi, ho⟩
        result := h.result }
    · exact h
  | finish =>
    simp only [Event.step, Event.apply]
    split
    · next hc =>
      obtain ⟨_, _, hall⟩ := hc
      refine { h with result := ?_ }
      intro rows hr d hd
      simp only [Option.some.injEq] at hr
      subst hr
      unfold Sys.read Config.expected
      apply flatMap_congr_mem
      intro t ht
      have hs := (List.all_eq_true.mp hall) t ht
      obtain ⟨i, hi⟩ := Option.isSome_iff_exists.mp hs
      obtain ⟨d', hd', hrp⟩ := h.readPrefix hi
      rw [hi]
      simp only
      rw [hrp]
      rcases hd with hd | hd
      · rw [hd] at hd'; cases hd'; rfl
      · rw [hd] at hd'; cases hd'
    · exact h

/-! ## Guarantees -/

variable {c : Config} {s : Sys}

theorem Reachable.inv (hc : c.Shipping) (h : Reachable c s) : Inv c s := by
  induction h with
  | init => exact Inv.init c
  | step e _ ih => exact ih.step hc e

/-- A committed attempt's output stays in the store and is its task's output under the recorded
decision, whatever restarts, sweeps, losses, and zombie writes happen. -/
theorem committed_readable (hc : c.Shipping) (h : Reachable c s) {t : Nat} {i : AttemptId}
    (hm : s.marker t = some i) : ∃ d, s.decision = some d ∧ s.readPrefix t i = c.reads d t :=
  (h.inv hc).readPrefix hm

/-- The result is every task's output under the one recorded decision: the rows of a run with
no restart. -/
theorem result_exact (hc : c.Shipping) (h : Reachable c s) {rows : List Nat}
    (hr : s.result = some rows) : ∃ d, rows = c.expected d := by
  cases hd : s.decision with
  | some d => exact ⟨d, (h.inv hc).result rows hr d (.inl hd)⟩
  | none => exact ⟨0, (h.inv hc).result rows hr 0 (.inr hd)⟩

/-- A restarted coordinator plans with the recorded decision. -/
theorem resumes_decision (hc : c.Shipping) (h : Reachable c s) {d : Nat} (hk : s.known = some d) :
    s.decision = some d := (h.inv hc).known d hk

/-- A task's committed attempt never changes (any configuration). -/
theorem marker_stable (e : Event) {t : Nat} {i : AttemptId} (hm : s.marker t = some i) :
    (e.step c s).marker t = some i := by
  cases e <;> simp only [Event.step, Event.apply] <;> (try split) <;> (try split) <;>
    (try split) <;> (try split) <;> (try exact hm) <;>
    (simp only [Sys.marker] at hm ⊢; exact markerOf_append_some _ _ _ _ _ hm)

/-! ## Necessity: each rule is needed -/

namespace Necessity

open Wvlet.Exchange.Recovery

def shipping : Config := { tasks := 2 }

/-- Task 0 commits under decision 0; the coordinator restarts and decides 1 before task 1 runs. -/
def redecideRun : List Event :=
  [.boot, .decide 0, .start 0, .write 0, .commit 0, .crash, .boot, .decide 1, .start 1, .write 1,
    .commit 1, .finish]

theorem shipping_keeps_decision :
    (run shipping redecideRun).result = some (shipping.expected 0) := by decide

theorem redecide_mixes :
    (run { shipping with keepDecision := false } redecideRun).result = some [0, 1, 1, 3] ∧
      [0, 1, 1, 3] ≠ shipping.expected 0 ∧ [0, 1, 1, 3] ≠ shipping.expected 1 := by decide

/-- A zombie attempt of task 0 writes; the restarted coordinator starts task 0 again. -/
def zombieRun : List Event :=
  [.boot, .decide 0, .start 0, .write 0, .crash, .boot, .start 0, .write 1, .commit 1, .start 1,
    .write 2, .commit 2, .finish]

theorem shipping_epoch_ids :
    (run shipping zombieRun).result = some (shipping.expected 0) := by decide

theorem reused_ids_mix :
    (run { shipping with epochIds := false } zombieRun).result = some [0, 1, 0, 1, 2, 3] := by
  decide

/-- An attempt writes, a sweep runs before it commits, then it commits. -/
def sweepRun : List Event :=
  [.boot, .decide 0, .start 0, .write 0, .sweep, .commit 0, .start 1, .write 1, .commit 1, .finish]

theorem shipping_sweep_keeps :
    (run shipping sweepRun).result = some (shipping.expected 0) := by decide

theorem unguarded_sweep_loses :
    (run { shipping with guardedSweep := false } sweepRun).result = some [2, 3] := by decide

end Necessity

end Wvlet.Exchange.Recovery
