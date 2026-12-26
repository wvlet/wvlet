/-
Licensed under the Apache License, Version 2.0.

Coordinator recovery under `durable` (`design/distributed.md`, Coordinator recovery): one consumer
stage of `tasks` tasks whose coordinator may crash and restart at any time, while workers keep
running the attempts they leased (zombies), writing their output and committing. A new coordinator
may also take the query over while an old one still runs: the old one goes on until it notices.

- The object store holds what survives a crash: the epochs claimed by coordinators and whether the
  last claim ended the query, the stage's
  re-planning decision (which buckets each task reads), the commit markers, and each attempt's
  output under its own prefix. The coordinator's memory (its epoch, attempt counter, and the
  decision it plans with) is lost in a crash.
- A coordinator that boots claims the next epoch and reads the recorded decision. Attempt ids are
  (epoch, number), so a new coordinator never hands out the prefix of an attempt an old one
  started. A decision is recorded with `putIfAbsent` before any task runs under it.
- A worker writes its attempt's output, then commits with `putIfAbsent` on the task's marker.
- A sweep deletes the output of attempts whose task committed another attempt.
- `finish` reads each task's committed output, in task order, and ends the query by claiming the
  epoch after its own with `putIfAbsent`. So a coordinator that another one replaced delivers
  nothing, and nobody takes over a query that ended. `abandon` ends a failed or cancelled query.
- `purge` deletes what the query wrote but its epochs, and only after the query ended. `forget`
  deletes the epochs later, the lowest first. A coordinator that stalled for so long finds the epoch
  after its own free again, so an end counts only while the coordinator's own epoch is there.

Under decision `d`, task `t` reads `Config.reads d t`; the decisions assign buckets differently,
so a result that mixes two decisions reads some bucket twice.

- `committed_readable`: a committed attempt's output stays in the store until the purge, whatever
  restarts, takeovers, sweeps, losses, and zombie writes happen.
- `result_exact`: the result is every task's output under the one recorded decision, the same
  rows as a run without a restart.
- `delivered_once`: at most one coordinator delivers the result.
- `marker_stable`: a task's committed attempt never changes before the purge.
- `Necessity`: a coordinator that decides again after a restart, attempt ids without the epoch,
  a sweep of uncommitted tasks' attempts, ending a query without claiming the next epoch, and ending
  one whose epochs are gone each change the result or deliver it twice.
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
  /-- A coordinator ends the query by claiming the epoch after its own. -/
  claimedEnd : Bool := true
  /-- An end counts only while the coordinator's own epoch is in the store. -/
  ownEpoch : Bool := true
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

/-- The memory of the coordinator of one epoch: its attempt counter and planned decision. -/
structure Coord where
  up : Bool
  counter : Nat
  known : Option Nat
  deriving DecidableEq, Repr

structure Sys where
  /-- The coordinators so far. The one at index `e` claimed epoch `e` (in the store). -/
  coords : List Coord
  /-- Store: the epoch after the last coordinator's is claimed as the query's end. -/
  ended : Bool
  /-- Store: what the query wrote was deleted, but its epochs. -/
  purged : Bool
  /-- Store: the epochs of the purged query were deleted too. -/
  forgotten : Bool
  /-- Store: the recorded decision. -/
  decision : Option Nat
  /-- Store: the commit markers, (task, attempt), in commit order. -/
  markers : List (Nat × AttemptId)
  /-- Workers: every attempt ever started. -/
  runs : List Run
  /-- The rows each `finish` delivered. -/
  results : List (List Nat)
  deriving DecidableEq, Repr

def Sys.init : Sys := ⟨[], false, false, false, none, [], [], []⟩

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

/-- Whether the coordinator of epoch `k` may end the query: nobody claimed the next epoch. Without
`ownEpoch`, deleted epochs look like that too. -/
def Sys.mayEnd (c : Config) (s : Sys) (k : Nat) : Bool :=
  !c.claimedEnd || (!s.ended && k + 1 == s.coords.length) || (!c.ownEpoch && s.forgotten)

inductive Event where
  /-- A coordinator starts: it claims the next epoch and reads the recorded decision. An earlier
  one may still run. -/
  | boot
  /-- Coordinator `k` crashes, or notices that it was replaced; workers keep running. -/
  | crash (k : Nat)
  /-- Coordinator `k` re-plans the stage with decision `d` (a no-op when one is recorded). -/
  | decide (k d : Nat)
  /-- Coordinator `k` leases a new attempt of task `t`, which hasn't committed. -/
  | start (k t : Nat)
  /-- Attempt `r` writes its output under its prefix. -/
  | write (r : Nat)
  /-- Attempt `r` commits with `putIfAbsent`; accepted when it won (or had won). -/
  | commit (r : Nat)
  /-- The worker running attempt `r` is lost. -/
  | lose (r : Nat)
  /-- Coordinator `k` deletes abandoned attempts' output. -/
  | sweep (k : Nat)
  /-- Every task committed: coordinator `k` reads the result, ends the query, and delivers it. -/
  | finish (k : Nat)
  /-- Coordinator `k` ends the query without a result: it failed or was cancelled. -/
  | abandon (k : Nat)
  /-- What the query wrote is deleted, after it ended. -/
  | purge
  /-- The epochs of a purged query are deleted. -/
  | forget
  deriving DecidableEq, Repr

/-- The coordinator of epoch `k`, while it runs. -/
def Sys.running (s : Sys) (k : Nat) : Option Coord := s.coords[k]?.filter (·.up)

/-- Apply an event: whether it was accepted, and the state after it. -/
def Event.apply (c : Config) (e : Event) (s : Sys) : Bool × Sys :=
  match e with
  | .boot =>
    if s.ended then (false, s)
    else
      (true, { s with coords := s.coords ++ [⟨true, 0, if c.keepDecision then s.decision else none⟩] })
  | .crash k =>
    match s.running k with
    | some _ => (true, { s with coords := update s.coords k fun x => { x with up := false, known := none } })
    | none => (false, s)
  | .decide k d =>
    match s.running k with
    | some x =>
      if x.known = none then
        let d' := if c.keepDecision then s.decision.getD d else d
        (true, { s with decision := some d',
                        coords := update s.coords k fun x => { x with known := some d' } })
      else (false, s)
    | none => (false, s)
  | .start k t =>
    match s.running k with
    | some x =>
      if t < c.tasks ∧ s.marker t = none then
        match x.known with
        | some d =>
          let id := (if c.epochIds then k else 0, x.counter)
          (true, { s with runs := s.runs ++ [⟨t, id, d, true, false, none⟩],
                          coords := update s.coords k fun x => { x with counter := x.counter + 1 } })
        | none => (false, s)
      else (false, s)
    | none => (false, s)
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
  | .sweep k =>
    match s.running k with
    | some _ =>
      (true, { s with runs := s.runs.map fun r => if s.keeps c r then r else { r with out := none } })
    | none => (false, s)
  | .finish k =>
    match s.running k with
    | some _ =>
      if s.mayEnd c k ∧ (List.range c.tasks).all (fun t => (s.marker t).isSome) then
        (true, { s with ended := true, results := s.results ++ [s.read c] })
      else (false, s)
    | none => (false, s)
  | .abandon k =>
    match s.running k with
    | some _ => if s.mayEnd c k then (true, { s with ended := true }) else (false, s)
    | none => (false, s)
  | .purge =>
    if s.ended ∧ s.purged = false then
      (true, { s with purged := true, decision := none, markers := [],
                      runs := s.runs.map fun r => { r with out := none } })
    else (false, s)
  | .forget =>
    if s.purged ∧ s.forgotten = false then (true, { s with forgotten := true }) else (false, s)

def Event.step (c : Config) (e : Event) (s : Sys) : Sys := (e.apply c s).2

def run (c : Config) (events : List Event) : Sys := events.foldl (fun s e => e.step c s) Sys.init

inductive Reachable (c : Config) : Sys → Prop where
  | init : Reachable c Sys.init
  | step {s : Sys} (e : Event) : Reachable c s → Reachable c (e.step c s)

/-- The shipping configuration. -/
def Config.Shipping (c : Config) : Prop :=
  c.epochIds = true ∧ c.keepDecision = true ∧ c.guardedSweep = true ∧ c.claimedEnd = true ∧
    c.ownEpoch = true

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

theorem getElem?_update {α : Type} (l : List α) (k i : Nat) (f : α → α) :
    (update l k f)[i]? = if i = k then l[i]?.map f else l[i]? := by
  induction l generalizing k i with
  | nil => simp [update]
  | cons y ys ih =>
    cases k <;> cases i <;> simp [update, ih]

theorem length_update {α : Type} (l : List α) (k : Nat) (f : α → α) :
    (update l k f).length = l.length := by
  induction l generalizing k with
  | nil => rfl
  | cons y ys ih => cases k <;> simp [update, ih]

theorem running_some {s : Sys} {k : Nat} {x : Coord} (h : s.running k = some x) :
    s.coords[k]? = some x := by
  simp only [Sys.running, Option.filter_eq_some_iff] at h
  exact h.1

/-! ## The invariant -/

/-- What holds until the query's objects are purged. -/
structure Inv (c : Config) (s : Sys) : Prop where
  epoch_lt : ∀ r ∈ s.runs, r.id.1 < s.coords.length
  counter : ∀ (k : Nat) (x : Coord), s.coords[k]? = some x → ∀ r ∈ s.runs, r.id.1 = k → r.id.2 < x.counter
  nodup : (s.runs.map Run.id).Nodup
  decision : ∀ r ∈ s.runs, s.decision = some r.decision
  known : ∀ (k : Nat) (x : Coord) (d : Nat), s.coords[k]? = some x → x.known = some d → s.decision = some d
  out : ∀ r ∈ s.runs, ∀ o, r.out = some o → o = c.reads r.decision r.task
  written : ∀ r ∈ s.runs, r.wrote = true → s.marker r.task = none → r.out.isSome
  marked : ∀ t i, s.marker t = some i → ∃ r ∈ s.runs, r.task = t ∧ r.id = i ∧ r.out.isSome

/-- What holds of the query's end, always. -/
structure Ended (c : Config) (s : Sys) : Prop where
  /-- The rows are every task's output under one decision. -/
  result : ∀ rows ∈ s.results, ∃ d, rows = c.expected d
  once : s.results.length ≤ 1
  delivered : s.results ≠ [] → s.ended = true
  purged : s.purged = true → s.ended = true

theorem Inv.init (c : Config) : Inv c Sys.init where
  epoch_lt := by simp [Sys.init]
  counter := by simp [Sys.init]
  nodup := by simp [Sys.init]
  decision := by simp [Sys.init]
  known := by simp [Sys.init]
  out := by simp [Sys.init]
  written := by simp [Sys.init]
  marked := by simp [Sys.init, Sys.marker, markerOf]

theorem Ended.init (c : Config) : Ended c Sys.init where
  result := by simp [Sys.init]
  once := by simp [Sys.init]
  delivered := by simp [Sys.init]
  purged := by simp [Sys.init]

/-- Coordinator `k`'s memory changes: its counter doesn't go back, and it knows the decision. -/
theorem Inv.updateCoord {c : Config} {s : Sys} (h : Inv c s) (k : Nat) (f : Coord → Coord)
    (hcnt : ∀ x, (f x).counter = x.counter)
    (hkn : ∀ x d, s.coords[k]? = some x → (f x).known = some d → s.decision = some d) :
    Inv c { s with coords := update s.coords k f } := by
  refine { h with epoch_lt := ?_, counter := ?_, known := ?_ }
  · intro r hr; simp only [length_update]; exact h.epoch_lt r hr
  · intro i x hx r hr he
    simp only [getElem?_update] at hx
    split at hx
    · obtain ⟨y, hy, rfl⟩ := Option.map_eq_some_iff.mp hx
      rw [hcnt]; exact h.counter i y hy r hr he
    · exact h.counter i x hx r hr he
  · intro i x d hx hk
    simp only [getElem?_update] at hx
    split at hx
    · next e =>
      subst e
      obtain ⟨y, hy, rfl⟩ := Option.map_eq_some_iff.mp hx
      exact hkn y d hy hk
    · exact h.known i x d hx hk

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
    intro i co hco y hy
    rcases mem_update _ _ _ _ hy with hy | ⟨x, hx, rfl⟩
    · exact h.counter i co hco y hy
    · rw [hid]; exact h.counter i co hco x hx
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

theorem Inv.step {c : Config} (hc : c.Shipping) {s : Sys} (e : Event) (h : Inv c s)
    (hp : (e.step c s).purged = false) : Inv c (e.step c s) := by
  obtain ⟨hep, hkd, hgs, _⟩ := hc
  cases e with
  | boot =>
    simp only [Event.step, Event.apply]
    split
    · exact h
    · refine { h with epoch_lt := ?_, counter := ?_, known := ?_ }
      · intro r hr
        simp only [List.length_append, List.length_singleton]
        exact Nat.lt_succ_of_lt (h.epoch_lt r hr)
      · intro k x hx r hr he
        have hl := h.epoch_lt r hr
        simp only at hx
        rw [List.getElem?_append_left (by omega)] at hx
        exact h.counter k x hx r hr he
      · intro k x d hx hk
        simp only [List.getElem?_append] at hx
        split at hx
        · exact h.known k x d hx hk
        · have := List.mem_of_getElem? hx
          simp only [List.mem_singleton] at this
          subst this
          simpa [hkd] using hk
  | crash k =>
    simp only [Event.step, Event.apply]
    split
    · exact h.updateCoord k _ (fun _ => rfl) (by simp)
    · exact h
  | decide k d =>
    simp only [Event.step, Event.apply]
    split
    · split
      · have hdec : Inv c { s with decision := some (s.decision.getD d) } := by
          cases hdc : s.decision with
          | some e =>
            have : { s with decision := some ((some e).getD d) } = s := by
              cases s; simp only at hdc; subst hdc; rfl
            rw [this]; exact h
          | none =>
            refine { h with decision := ?_, known := ?_ }
            · intro r hr; have := h.decision r hr; rw [hdc] at this; cases this
            · intro i x d' hx hk; have := h.known i x d' hx hk; rw [hdc] at this; cases this
        exact hdec.updateCoord k _ (fun _ => rfl) (by intro x d' _ hk; exact hk)
      · exact h
    · exact h
  | start k t =>
    simp only [Event.step, Event.apply]
    split
    · next x hx =>
      have hx := running_some hx
      split
      · next hm =>
        obtain ⟨_, hm⟩ := hm
        split
        · next d hk =>
          have hd := h.known k x d hx hk
          have hlt : k < s.coords.length := (List.getElem?_eq_some_iff.mp hx).1
          exact {
            epoch_lt := by
              intro r hr
              simp only [length_update]
              rcases List.mem_append.mp hr with hr | hr
              · exact h.epoch_lt r hr
              · simp only [List.mem_singleton] at hr; subst hr; exact hlt
            counter := by
              intro i y hy r hr he
              simp only [getElem?_update] at hy
              rcases List.mem_append.mp hr with hr | hr
              · split at hy
                · obtain ⟨z, hz, rfl⟩ := Option.map_eq_some_iff.mp hy
                  exact Nat.lt_succ_of_lt (h.counter i z hz r hr he)
                · exact h.counter i y hy r hr he
              · simp only [List.mem_singleton] at hr
                subst hr
                simp only at he
                subst he
                simp only [ite_true, hx, Option.map_some, Option.some.injEq] at hy
                subst hy
                simp
            nodup := by
              simp only [List.map_append, List.map_cons, List.map_nil]
              rw [List.nodup_append]
              refine ⟨h.nodup, List.nodup_cons.mpr ⟨by simp, List.nodup_nil⟩, ?_⟩
              intro a ha b hb
              simp only [List.mem_singleton] at hb
              subst hb
              intro e
              obtain ⟨r, hr, rfl⟩ := List.mem_map.mp ha
              have := h.counter k x hx r hr (by rw [e])
              rw [e] at this
              simp at this
            decision := by
              intro r hr
              rcases List.mem_append.mp hr with hr | hr
              · exact h.decision r hr
              · simp only [List.mem_singleton] at hr; subst hr; exact hd
            known := by
              intro i y d' hy hk'
              simp only [getElem?_update] at hy
              split at hy
              · obtain ⟨z, hz, rfl⟩ := Option.map_eq_some_iff.mp hy
                exact h.known i z d' hz hk'
              · exact h.known i y d' hy hk'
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
              exact ⟨r, List.mem_append_left _ hr, h1, h2, h3⟩ }
        · exact h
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
  | sweep k =>
    simp only [Event.step, Event.apply]
    split
    · show Inv c { s with runs := s.runs.map (s.swept c) }
      exact {
        epoch_lt := by
          intro y hy
          obtain ⟨x, hx, rfl⟩ := List.mem_map.mp hy
          rw [swept_id]; exact h.epoch_lt x hx
        counter := by
          intro i co hco y hy
          obtain ⟨x, hx, rfl⟩ := List.mem_map.mp hy
          rw [swept_id]; exact h.counter i co hco x hx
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
          exact ⟨r, List.mem_map.mpr ⟨r, hr, swept_keep c s r hk⟩, ht, hi, ho⟩ }
    · exact h
  | finish k =>
    simp only [Event.step, Event.apply]
    split
    · split
      · exact { h with }
      · exact h
    · exact h
  | abandon k =>
    simp only [Event.step, Event.apply]
    split
    · split
      · exact { h with }
      · exact h
    · exact h
  | purge =>
    simp only [Event.step, Event.apply] at hp ⊢
    split
    · next hc => simp [hc] at hp
    · exact h
  | forget =>
    simp only [Event.step, Event.apply]
    split
    · exact { h with }
    · exact h

/-- When every task committed, the read is every task's output under the recorded decision. -/
theorem Inv.read_exact {c : Config} {s : Sys} (h : Inv c s)
    (hall : (List.range c.tasks).all (fun t => (s.marker t).isSome) = true) :
    ∃ d, s.read c = c.expected d := by
  refine ⟨s.decision.getD 0, ?_⟩
  unfold Sys.read Config.expected
  apply flatMap_congr_mem
  intro t ht
  obtain ⟨i, hi⟩ := Option.isSome_iff_exists.mp ((List.all_eq_true.mp hall) t ht)
  obtain ⟨d, hd, hrp⟩ := h.readPrefix hi
  rw [hi, hd]
  exact hrp

/-- An event that neither ends nor purges the query leaves its end as it is. -/
theorem Ended.congr {c : Config} {s s' : Sys} (h : Ended c s) (hr : s'.results = s.results)
    (he : s'.ended = s.ended) (hp : s'.purged = s.purged) : Ended c s' where
  result := by rw [hr]; exact h.result
  once := by rw [hr]; exact h.once
  delivered := by rw [hr, he]; exact h.delivered
  purged := by rw [hp, he]; exact h.purged

theorem Ended.step {c : Config} (hc : c.Shipping) {s : Sys} (e : Event) (h : Ended c s)
    (hi : s.purged = false → Inv c s) : Ended c (e.step c s) := by
  obtain ⟨_, _, _, hce, hoe⟩ := hc
  cases e with
  | finish k =>
    simp only [Event.step, Event.apply]
    split
    · split
      · next hm =>
        obtain ⟨hm, hall⟩ := hm
        have hne : s.ended = false := by
          simp only [Sys.mayEnd, hce, hoe, Bool.not_true, Bool.false_or, Bool.false_and,
            Bool.or_false, Bool.and_eq_true, Bool.not_eq_true'] at hm
          exact hm.1
        have hnil : s.results = [] := by
          cases hr : s.results with
          | nil => rfl
          | cons a l =>
            have := h.delivered (by simp [hr])
            rw [hne] at this; cases this
        have hnp : s.purged = false := by
          cases hp : s.purged with
          | false => rfl
          | true => have := h.purged hp; rw [hne] at this; cases this
        exact {
          result := by
            intro rows hr
            simp only [hnil, List.nil_append, List.mem_singleton] at hr
            subst hr
            exact (hi hnp).read_exact hall
          once := by simp [hnil]
          delivered := fun _ => rfl
          purged := fun _ => rfl }
      · exact h
    · exact h
  | abandon k =>
    simp only [Event.step, Event.apply]
    split
    · split
      · exact { h with delivered := fun _ => rfl, purged := fun _ => rfl }
      · exact h
    · exact h
  | purge =>
    simp only [Event.step, Event.apply]
    split
    · next hc => exact { h with purged := fun _ => hc.1 }
    · exact h
  | _ =>
    simp only [Event.step, Event.apply]
    (repeat' split) <;> exact h.congr rfl rfl rfl

/-- Nothing brings back a purged query. -/
theorem purged_stays {c : Config} {s : Sys} (e : Event) (h : (e.step c s).purged = false) :
    s.purged = false := by
  cases e <;> simp only [Event.step, Event.apply] at h <;> (repeat' split at h) <;> simp_all

/-! ## Guarantees -/

variable {c : Config} {s : Sys}

theorem Reachable.invs (hc : c.Shipping) (h : Reachable c s) :
    (s.purged = false → Inv c s) ∧ Ended c s := by
  induction h with
  | init => exact ⟨fun _ => Inv.init c, Ended.init c⟩
  | step e _ ih =>
    exact ⟨fun hp => (ih.1 (purged_stays e hp)).step hc e hp, ih.2.step hc e ih.1⟩

/-- Until the purge, a committed attempt's output stays in the store and is its task's output under
the recorded decision, whatever restarts, takeovers, sweeps, losses, and zombie writes happen. -/
theorem committed_readable (hc : c.Shipping) (h : Reachable c s) (hp : s.purged = false) {t : Nat}
    {i : AttemptId} (hm : s.marker t = some i) :
    ∃ d, s.decision = some d ∧ s.readPrefix t i = c.reads d t :=
  ((h.invs hc).1 hp).readPrefix hm

/-- The result is every task's output under the one recorded decision: the rows of a run with
no restart. -/
theorem result_exact (hc : c.Shipping) (h : Reachable c s) {rows : List Nat}
    (hr : rows ∈ s.results) : ∃ d, rows = c.expected d := (h.invs hc).2.result rows hr

/-- At most one coordinator delivers the result, however many ran the query at once. -/
theorem delivered_once (hc : c.Shipping) (h : Reachable c s) : s.results.length ≤ 1 :=
  (h.invs hc).2.once

/-- A query is purged only after it ended, and no coordinator starts on it after that. -/
theorem purged_ended (hc : c.Shipping) (h : Reachable c s) (hp : s.purged = true) :
    s.ended = true ∧ Event.apply c .boot s = (false, s) := by
  have := (h.invs hc).2.purged hp
  simp [Event.apply, this]

/-- A coordinator that another one replaced can't end the query. -/
theorem replaced_cannot_end (hc : c.Shipping) {k : Nat} (hk : k + 1 < s.coords.length) :
    Event.apply c (.finish k) s = (false, s) ∧ Event.apply c (.abandon k) s = (false, s) := by
  have hm : s.mayEnd c k = false := by
    have : (k + 1 == s.coords.length) = false := by simp; omega
    simp [Sys.mayEnd, hc.2.2.2.1, hc.2.2.2.2, this]
  constructor <;> simp only [Event.apply, hm] <;> split <;> simp

/-- Nobody ends a query again, even once its epochs are gone. -/
theorem ended_stays (hc : c.Shipping) (h : s.ended = true) (k : Nat) :
    Event.apply c (.finish k) s = (false, s) ∧ Event.apply c (.abandon k) s = (false, s) := by
  have hm : s.mayEnd c k = false := by simp [Sys.mayEnd, hc.2.2.2.1, hc.2.2.2.2, h]
  constructor <;> simp only [Event.apply, hm] <;> split <;> simp

/-- A restarted coordinator plans with the recorded decision. -/
theorem resumes_decision (hc : c.Shipping) (h : Reachable c s) (hp : s.purged = false) {k d : Nat}
    {x : Coord} (hx : s.coords[k]? = some x) (hk : x.known = some d) : s.decision = some d :=
  ((h.invs hc).1 hp).known k x d hx hk

/-- A task's committed attempt never changes before the purge (any configuration). -/
theorem marker_stable (e : Event) (he : e ≠ .purge) {t : Nat} {i : AttemptId}
    (hm : s.marker t = some i) : (e.step c s).marker t = some i := by
  cases e <;> simp only [Event.step, Event.apply] <;> (try exact absurd rfl he) <;>
    (repeat' split) <;> (try exact hm) <;>
    (simp only [Sys.marker] at hm ⊢; exact markerOf_append_some _ _ _ _ _ hm)

/-! ## Necessity: each rule is needed -/

namespace Necessity

open Wvlet.Exchange.Recovery

def shipping : Config := { tasks := 2 }

/-- Task 0 commits under decision 0; the coordinator restarts and decides 1 before task 1 runs. -/
def redecideRun : List Event :=
  [.boot, .decide 0 0, .start 0 0, .write 0, .commit 0, .crash 0, .boot, .decide 1 1, .start 1 1,
    .write 1, .commit 1, .finish 1]

theorem shipping_keeps_decision :
    (run shipping redecideRun).results = [shipping.expected 0] := by decide

theorem redecide_mixes :
    (run { shipping with keepDecision := false } redecideRun).results = [[0, 1, 1, 3]] ∧
      [0, 1, 1, 3] ≠ shipping.expected 0 ∧ [0, 1, 1, 3] ≠ shipping.expected 1 := by decide

/-- A zombie attempt of task 0 writes; the restarted coordinator starts task 0 again. -/
def zombieRun : List Event :=
  [.boot, .decide 0 0, .start 0 0, .write 0, .crash 0, .boot, .start 1 0, .write 1, .commit 1,
    .start 1 1, .write 2, .commit 2, .finish 1]

theorem shipping_epoch_ids :
    (run shipping zombieRun).results = [shipping.expected 0] := by decide

theorem reused_ids_mix :
    (run { shipping with epochIds := false } zombieRun).results = [[0, 1, 0, 1, 2, 3]] := by
  decide

/-- An attempt writes, a sweep runs before it commits, then it commits. -/
def sweepRun : List Event :=
  [.boot, .decide 0 0, .start 0 0, .write 0, .sweep 0, .commit 0, .start 0 1, .write 1, .commit 1,
    .finish 0]

theorem shipping_sweep_keeps :
    (run shipping sweepRun).results = [shipping.expected 0] := by decide

theorem unguarded_sweep_loses :
    (run { shipping with guardedSweep := false } sweepRun).results = [[2, 3]] := by decide

/-- A second coordinator takes the query over while the first still runs. Both see every task
commit, and the first ends the query first. -/
def takeoverRun : List Event :=
  [.boot, .decide 0 0, .start 0 0, .write 0, .commit 0, .boot, .start 0 1, .start 1 1, .write 2,
    .commit 2, .finish 0, .finish 1, .purge]

theorem shipping_delivers_once :
    (run shipping takeoverRun).results = [shipping.expected 0] := by decide

theorem unclaimed_end_delivers_twice :
    (run { shipping with claimedEnd := false } takeoverRun).results =
      [shipping.expected 0, shipping.expected 0] := by decide

/-- After the takeover, the epochs are deleted before the replaced coordinator tries to end the
query, and workers commit again. -/
def forgottenRun : List Event :=
  takeoverRun ++ [.forget, .commit 0, .commit 2, .finish 0, .boot]

theorem shipping_forgets :
    (run shipping forgottenRun).results = [shipping.expected 0] := by decide

theorem forgotten_epoch_delivers_twice :
    (run { shipping with ownEpoch := false } forgottenRun).results =
      [shipping.expected 0, []] := by decide

/-- The replaced coordinator fails, ends the query, and purges what the new one still needs. -/
def replacedPurgeRun : List Event :=
  [.boot, .decide 0 0, .start 0 0, .write 0, .commit 0, .boot, .start 1 1, .write 1, .abandon 0,
    .purge, .commit 1, .start 1 0, .commit 2, .write 2, .commit 2, .finish 1]

theorem shipping_keeps_objects :
    (run shipping replacedPurgeRun).results = [shipping.expected 0] := by decide

theorem unclaimed_end_loses :
    (run { shipping with claimedEnd := false } replacedPurgeRun).results = [[0, 1]] := by decide

end Necessity

end Wvlet.Exchange.Recovery
