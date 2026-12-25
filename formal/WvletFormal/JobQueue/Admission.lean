/-
Licensed under the Apache License, Version 2.0.

Model of the server's job admission (`wvlet.lang.server.job.JobQueues`): a tree of queues with
limits on every node, weighted fair choice between siblings, one running job per session, and a check
that the engine a job runs on has room.

The tree is flat here: a queue is the list of names below the root (`[]` is the root), a job waits
in a leaf, and what a node holds is what its descendants hold. `Config` gives each node its limits.
An admin may change the limits while jobs wait and run, so a system takes each step under the
configuration of that moment.
-/

namespace Wvlet.JobQueue

abbrev Path := List String

/-- The settings of a queue (`QueueLimits` in Scala); `none` is no limit of its own. -/
structure Limits where
  maxRunning : Option Nat := none
  maxQueued : Option Nat := none
  weight : Nat := 1
  priority : Nat := 0
  deriving Repr

abbrev Config := Path → Limits

structure Job where
  id : Nat
  session : Nat
  path : Path
  engine : Nat := 0
  deriving DecidableEq, Repr

/-- Waiting jobs, oldest first, and running jobs. -/
structure State where
  queued : List Job
  running : List Job

/-- Whether queue `p` or one of its descendants holds job `j`. -/
def under (p : Path) (j : Job) : Bool := j.path.take p.length == p

def count (p : Path) (js : List Job) : Nat := js.countP (under p)

/-- Whether a limit leaves room for one more job. -/
def fits (limit : Option Nat) (n : Nat) : Bool :=
  match limit with
  | none => true
  | some m => decide (n < m)

/-- The queues a job counts against: the root down to its leaf. -/
def ancestors (path : Path) : List Path := (List.range (path.length + 1)).map path.take

/-- The engine that is the server's own process. -/
abbrev serverEngine : Nat := 0

/-- The server's cluster: its workers run the queries, and the server's process collects the results. -/
abbrev clusterEngine : Nat := 1

/--
What the engines can take (`EngineCapacity` in Scala). Engines other than the two above are remote.

* `limit`: jobs an engine may run at once.
* `memory`, `cpu`: whether the server's process has memory left, and its machine CPUs.
* `workers`: whether the cluster has a worker that takes tasks.
* `workerMemory`: whether all those workers have memory left.
* `others`: jobs each engine runs that this tree doesn't hold: queries and the stages of flows wait
  in trees of their own, and share the engines.
-/
structure Engines where
  limit : Nat → Option Nat := fun _ => none
  memory : Bool := true
  cpu : Bool := true
  workers : Bool := true
  workerMemory : Bool := true
  others : Nat → Nat := fun _ => 0

/-- The jobs engine `e` runs, inside and outside this tree. -/
def Engines.load (eng : Engines) (running : List Job) (e : Nat) : Nat :=
  eng.others e + running.countP (·.engine == e)

/-- The jobs that hold memory of the server's process. -/
def Engines.hosted (eng : Engines) (running : List Job) : Nat :=
  eng.load running serverEngine + eng.load running clusterEngine

/-- Whether engine `e` has what its jobs need. What only running jobs release never holds back the
first job; a cluster without workers holds back every one. -/
def Engines.supplies (eng : Engines) (running : List Job) (e : Nat) : Bool :=
  if e = serverEngine then
    (eng.memory || eng.hosted running == 0) && (eng.cpu || eng.load running serverEngine == 0)
  else if e = clusterEngine then
    eng.workers && (eng.memory || eng.hosted running == 0) &&
      (eng.workerMemory || eng.load running clusterEngine == 0)
  else true

/-- Whether engine `e` takes one more job. -/
def Engines.hasRoom (eng : Engines) (running : List Job) (e : Nat) : Bool :=
  fits (eng.limit e) (eng.load running e) && eng.supplies running e

/-- Every queue on the job's path has a free slot, its session runs nothing, and its engine has
room. -/
def startable (cfg : Config) (eng : Engines) (running : List Job) (j : Job) : Bool :=
  ((ancestors j.path).all (fun p => fits (cfg p).maxRunning (count p running)) &&
    !running.any (fun r => r.session == j.session)) && eng.hasRoom running j.engine

/--
Whether queue `p` is served before its sibling `q`: a higher priority first, then the smaller
share `running / weight`, compared without division. Neither before the other is a tie, which the
oldest waiting job decides.
-/
def before (cfg : Config) (running : List Job) (p q : Path) : Bool :=
  decide ((cfg q).priority < (cfg p).priority) ||
    (decide ((cfg p).priority = (cfg q).priority) &&
      decide (count p running * (cfg q).weight < count q running * (cfg p).weight))

/-- The first job of `j :: js` whose queue at depth `d` no other one is served before. -/
def best (cfg : Config) (running : List Job) (d : Nat) (j : Job) (js : List Job) : Job :=
  js.foldl (fun b x => if before cfg running (x.path.take d) (b.path.take d) then x else b) j

/-- Keeps the jobs of the queue at depth `d` that is served next. -/
def narrow (cfg : Config) (running : List Job) (d : Nat) : List Job → List Job
  | [] => []
  | j :: js =>
    (j :: js).filter fun x => x.path.take d == (best cfg running d j js).path.take d

/-- The jobs left after choosing a queue at each of the depths 1 to `d`. -/
def descend (cfg : Config) (running : List Job) (cands : List Job) : Nat → List Job
  | 0 => cands
  | d + 1 => narrow cfg running (d + 1) (descend cfg running cands d)

def depth (js : List Job) : Nat := js.foldl (fun n j => max n j.path.length) 0

/-- The waiting job that starts next: the oldest one of the leaf the descent reaches. -/
def pick (cfg : Config) (eng : Engines) (s : State) : Option Job :=
  let cands := s.queued.filter (startable cfg eng s.running)
  (descend cfg s.running cands (depth cands)).head?

/-! ## The operations -/

/-- Admits a job, unless a queue on its path already holds `maxQueued` waiting jobs. -/
def submit (cfg : Config) (j : Job) (s : State) : Option State :=
  if (ancestors j.path).all (fun p => fits (cfg p).maxQueued (count p s.queued)) then
    some { s with queued := s.queued ++ [j] }
  else none

/-- Starts one job. -/
def startNext (cfg : Config) (eng : Engines) (s : State) : Option (Job × State) :=
  (pick cfg eng s).map fun j =>
    (j, { queued := s.queued.filter (·.id != j.id), running := j :: s.running })

def cancel (id : Nat) (s : State) : State := { s with queued := s.queued.filter (·.id != id) }
def finish (id : Nat) (s : State) : State := { s with running := s.running.filter (·.id != id) }

/-! ## The choice -/

theorem best_mem (cfg : Config) (running : List Job) (d : Nat) (js : List Job) :
    ∀ j, best cfg running d j js ∈ j :: js := by
  induction js with
  | nil => intro j; simp [best]
  | cons x xs ih =>
    intro j
    simp only [best, List.foldl_cons]
    split
    · have := ih x; simp only [best] at this; simp only [List.mem_cons] at this ⊢
      rcases this with h | h
      · exact .inr (.inl h)
      · exact .inr (.inr h)
    · have := ih j; simp only [best] at this; simp only [List.mem_cons] at this ⊢
      rcases this with h | h
      · exact .inl h
      · exact .inr (.inr h)

theorem before_irrefl (cfg : Config) (running : List Job) (p : Path) :
    before cfg running p p = false := by
  simp [before]

/-- Weights are at least 1 (checked when the queues are read). -/
def Config.Valid (cfg : Config) : Prop := ∀ p, 0 < (cfg p).weight

private theorem share_trans {ra rb rc wa wb wc : Nat} (hb : 0 < wb)
    (h1 : ra * wc < rc * wa) (h2 : rc * wb < rb * wc) : ra * wb < rb * wa := by
  have e1 : ra * wc * wb < rc * wa * wb := Nat.mul_lt_mul_of_pos_right h1 hb
  have e2 : rc * wb * wa ≤ rb * wc * wa := Nat.mul_le_mul_right _ (Nat.le_of_lt h2)
  have e3 : ra * wb * wc < rb * wa * wc := by
    calc ra * wb * wc = ra * wc * wb := by ac_rfl
      _ < rc * wa * wb := e1
      _ = rc * wb * wa := by ac_rfl
      _ ≤ rb * wc * wa := e2
      _ = rb * wa * wc := by ac_rfl
  exact Nat.lt_of_mul_lt_mul_right e3

theorem before_trans {cfg : Config} (hv : cfg.Valid) (running : List Job) {p q r : Path}
    (h1 : before cfg running p q = true) (h2 : before cfg running q r = true) :
    before cfg running p r = true := by
  simp only [before, Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq] at *
  rcases h1 with h1 | ⟨e1, h1⟩ <;> rcases h2 with h2 | ⟨e2, h2⟩
  · exact .inl (by omega)
  · exact .inl (by omega)
  · exact .inl (by omega)
  · exact .inr ⟨by omega, share_trans (hv r) h1 h2⟩

/-- No job's queue at depth `d` is served before the chosen one's. -/
theorem best_first {cfg : Config} (hv : cfg.Valid) (running : List Job) (d : Nat)
    (js : List Job) : ∀ j, ∀ x ∈ j :: js,
      before cfg running (x.path.take d) ((best cfg running d j js).path.take d) = false := by
  suffices h : ∀ j, ∀ y, (y = j ∨ y ∈ js ∨
      before cfg running (y.path.take d) (j.path.take d) = false) →
      before cfg running (y.path.take d) ((best cfg running d j js).path.take d) = false by
    intro j x hx
    rcases List.mem_cons.mp hx with h' | h'
    · exact h j x (.inl h')
    · exact h j x (.inr (.inl h'))
  induction js with
  | nil =>
    intro j y hy
    simp only [best, List.foldl_nil]
    rcases hy with rfl | h | h
    · exact before_irrefl _ _ _
    · simp at h
    · exact h
  | cons a as ih =>
    intro j y hy
    simp only [best, List.foldl_cons]
    split
    next hab =>
      apply ih a y
      rcases hy with rfl | h | h
      · right; right
        cases hc : before cfg running (y.path.take d) (a.path.take d) with
        | false => rfl
        | true => have := before_trans hv running hc hab; simp [before_irrefl] at this
      · rcases List.mem_cons.mp h with rfl | h
        · exact .inl rfl
        · exact .inr (.inl h)
      · right; right
        cases hc : before cfg running (y.path.take d) (a.path.take d) with
        | false => rfl
        | true => have := before_trans hv running hc hab; simp [h] at this
    next hab =>
      apply ih j y
      rcases hy with rfl | h | h
      · exact .inl rfl
      · rcases List.mem_cons.mp h with rfl | h
        · exact .inr (.inr (by simpa using hab))
        · exact .inr (.inl h)
      · exact .inr (.inr h)

theorem narrow_sub (cfg : Config) (running : List Job) (d : Nat) (js : List Job) :
    ∀ x ∈ narrow cfg running d js, x ∈ js := by
  cases js with
  | nil => simp [narrow]
  | cons j js => intro x hx; exact (List.mem_filter.mp hx).1

theorem narrow_ne_nil (cfg : Config) (running : List Job) (d : Nat) (js : List Job)
    (h : js ≠ []) : narrow cfg running d js ≠ [] := by
  cases js with
  | nil => exact absurd rfl h
  | cons j js =>
    exact List.ne_nil_of_mem (a := best cfg running d j js)
      (List.mem_filter.mpr ⟨best_mem cfg running d js j, by simp⟩)

theorem descend_sub (cfg : Config) (running cands : List Job) (d : Nat) :
    ∀ x ∈ descend cfg running cands d, x ∈ cands := by
  induction d with
  | zero => intro x hx; exact hx
  | succ d ih => intro x hx; exact ih x (narrow_sub _ _ _ _ x hx)

theorem descend_ne_nil (cfg : Config) (running cands : List Job) (h : cands ≠ []) (d : Nat) :
    descend cfg running cands d ≠ [] := by
  induction d with
  | zero => exact h
  | succ d ih => exact narrow_ne_nil _ _ _ _ ih

private theorem take_of_take_succ {α} {a b : List α} {d : Nat} (h : a.take (d + 1) = b.take (d + 1)) :
    a.take d = b.take d := by
  have := congrArg (List.take d) h
  simpa [List.take_take, Nat.min_eq_left (Nat.le_succ d)] using this

/-- The descent keeps every candidate of the queue it is in. -/
theorem descend_queue (cfg : Config) (running cands : List Job) (d : Nat) {j x : Job}
    (hj : j ∈ descend cfg running cands d) (hx : x ∈ cands)
    (h : x.path.take d = j.path.take d) : x ∈ descend cfg running cands d := by
  induction d with
  | zero => exact hx
  | succ d ih =>
    have hj' := narrow_sub _ _ _ _ j hj
    have hx' := ih hj' (take_of_take_succ h)
    simp only [descend] at hj ⊢
    cases hc : descend cfg running cands d with
    | nil => rw [hc] at hx'; simp at hx'
    | cons c cs =>
      rw [hc] at hj hx'
      simp only [narrow, List.mem_filter, beq_iff_eq] at hj ⊢
      exact ⟨hx', by rw [h, hj.2]⟩

/-- A job the descent kept to depth `n` was kept at every smaller depth. -/
theorem descend_mono (cfg : Config) (running cands : List Job) {d n : Nat} (h : d ≤ n) :
    ∀ x ∈ descend cfg running cands n, x ∈ descend cfg running cands d := by
  induction n with
  | zero => intro x hx; have : d = 0 := by omega
            subst this; exact hx
  | succ n ih =>
    intro x hx
    by_cases hd : d = n + 1
    · subst hd; exact hx
    · exact ih (by omega) x (narrow_sub _ _ _ _ x hx)

theorem pick_candidate {cfg : Config} {eng : Engines} {s : State} {j : Job} (h : pick cfg eng s = some j) :
    j ∈ s.queued ∧ startable cfg eng s.running j = true := by
  have := descend_sub _ _ _ _ j (List.mem_of_head? h)
  exact List.mem_filter.mp this

/-- A free slot never stays empty while a job could take it. -/
theorem pick_none_iff (cfg : Config) (eng : Engines) (s : State) :
    pick cfg eng s = none ↔ ∀ j ∈ s.queued, startable cfg eng s.running j = false := by
  unfold pick
  constructor
  · intro h j hj
    cases hs : startable cfg eng s.running j with
    | false => rfl
    | true =>
      exact absurd (List.head?_eq_none_iff.mp h)
        (descend_ne_nil _ _ _ (List.ne_nil_of_mem (List.mem_filter.mpr ⟨hj, hs⟩)) _)
  · intro h
    have hn : s.queued.filter (startable cfg eng s.running) = [] := by
      rw [List.filter_eq_nil_iff]; intro j hj; simp [h j hj]
    simp [hn, depth, descend]

/--
Fairness between siblings, at every level of the tree: when `j` starts, no startable job `x` waits
in a sibling (at depth `d + 1`, below the same queue at depth `d`) that is served before `j`'s.
-/
theorem pick_fair {cfg : Config} {eng : Engines} (hv : cfg.Valid) {s : State} {j x : Job} (d : Nat)
    (h : pick cfg eng s = some j) (hx : x ∈ s.queued) (hs : startable cfg eng s.running x = true)
    (hd : d < depth (s.queued.filter (startable cfg eng s.running)))
    (hp : x.path.take d = j.path.take d) :
    before cfg s.running (x.path.take (d + 1)) (j.path.take (d + 1)) = false := by
  have hj := descend_mono cfg s.running _ (Nat.succ_le_of_lt hd) j (List.mem_of_head? h)
  have hj' := descend_mono cfg s.running _ (Nat.le_succ d) j hj
  have hx' := descend_queue cfg s.running _ d hj' (List.mem_filter.mpr ⟨hx, hs⟩) hp
  simp only [descend] at hj
  cases hc : descend cfg s.running (s.queued.filter (startable cfg eng s.running)) d with
  | nil => rw [hc] at hx'; simp at hx'
  | cons c cs =>
    rw [hc] at hj hx'
    simp only [narrow, List.mem_filter, beq_iff_eq] at hj
    rw [hj.2]
    exact best_first hv s.running (d + 1) cs c x hx'

/--
A queue with nothing running is never passed over for a sibling of its priority that has running
jobs, so weights alone never starve a queue.
-/
theorem pick_idle_first {cfg : Config} {eng : Engines} (hv : cfg.Valid) {s : State} {j x : Job} (d : Nat)
    (h : pick cfg eng s = some j) (hx : x ∈ s.queued) (hs : startable cfg eng s.running x = true)
    (hd : d < depth (s.queued.filter (startable cfg eng s.running)))
    (hp : x.path.take d = j.path.take d)
    (hprio : (cfg (x.path.take (d + 1))).priority = (cfg (j.path.take (d + 1))).priority)
    (hidle : count (x.path.take (d + 1)) s.running = 0) :
    count (j.path.take (d + 1)) s.running = 0 := by
  have := pick_fair hv d h hx hs hd hp
  simp only [before, hprio, hidle, Bool.or_eq_false_iff, Bool.and_eq_false_iff,
    decide_eq_false_iff_not] at this
  rcases this.2 with h' | h'
  · exact absurd trivial h'
  · have hw := hv (x.path.take (d + 1))
    rcases Nat.eq_zero_or_pos (count (j.path.take (d + 1)) s.running) with h0 | h0
    · exact h0
    · exact absurd (by simpa using Nat.mul_pos h0 hw) h'

/--
With one queue (every job on the same path), the oldest startable job runs next: what the server
did before it had queues.
-/
theorem pick_single (cfg : Config) (eng : Engines) (s : State) (q : Path) (h : ∀ j ∈ s.queued, j.path = q) :
    pick cfg eng s = s.queued.find? (startable cfg eng s.running) := by
  have key : ∀ d, descend cfg s.running (s.queued.filter (startable cfg eng s.running)) d =
      s.queued.filter (startable cfg eng s.running) := by
    intro d
    induction d with
    | zero => rfl
    | succ d ih =>
      simp only [descend, ih]
      cases hc : s.queued.filter (startable cfg eng s.running) with
      | nil => rfl
      | cons c cs =>
        have hq : ∀ x ∈ c :: cs, x.path = q := fun x hx =>
          h x (List.mem_filter.mp (hc ▸ hx)).1
        simp only [narrow]
        rw [List.filter_eq_self]
        intro x hx
        rw [hq x hx, hq _ (best_mem cfg s.running (d + 1) cs c)]
        simp
  simp only [pick, key, List.head?_filter]

/-! ## The system -/

/-- The state, the id supply, and the ids of the jobs started so far (newest first). -/
structure Sys where
  state : State
  next : Nat
  started : List Nat

inductive Event where
  | submit (session : Nat) (path : Path) (engine : Nat)
  | start (engines : Engines)
  | cancel (id : Nat)
  | finish (id : Nat)

def Event.apply (cfg : Config) : Event → Sys → Sys
  | .submit session path engine, s =>
    match JobQueue.submit cfg ⟨s.next, session, path, engine⟩ s.state with
    | some st => { s with state := st, next := s.next + 1 }
    | none => s
  | .start r, s =>
    match startNext cfg r s.state with
    | some (j, st) => { s with state := st, started := j.id :: s.started }
    | none => s
  | .cancel id, s => { s with state := JobQueue.cancel id s.state }
  | .finish id, s => { s with state := JobQueue.finish id s.state }

def Sys.init : Sys := ⟨⟨[], []⟩, 0, []⟩

inductive Reachable (cfg : Config) : Sys → Prop where
  | init : Reachable cfg Sys.init
  | step {s : Sys} (e : Event) : Reachable cfg s → Reachable cfg (e.apply cfg s)

/-- `n` is within a limit. -/
def Within (limit : Option Nat) (n : Nat) : Prop := ∀ m, limit = some m → n ≤ m

theorem Within.mono {limit : Option Nat} {n n' : Nat} (h : Within limit n) (hn : n' ≤ n) :
    Within limit n' := fun m hm => Nat.le_trans hn (h m hm)

theorem Within.of_fits {limit : Option Nat} {n : Nat} (h : fits limit n = true) :
    Within limit (n + 1) := by
  intro m hm; subst hm; simp only [fits, decide_eq_true_eq] at h; omega

theorem mem_ancestors {p : Path} {j : Job} (h : under p j = true) : p ∈ ancestors j.path := by
  simp only [under, beq_iff_eq] at h
  have hl : p.length ≤ j.path.length := by
    have := congrArg List.length h; simp at this; omega
  exact List.mem_map.mpr ⟨p.length, List.mem_range.mpr (by omega), h⟩

theorem count_filter_le (p : Path) (f : Job → Bool) (js : List Job) :
    count p (js.filter f) ≤ count p js := List.Sublist.countP_le List.filter_sublist

/-- What holds whatever limits the steps ran under. -/
structure Base (s : Sys) : Prop where
  sessions : (s.state.running.map (·.session)).Nodup
  queued_ids : (s.state.queued.map (·.id)).Nodup
  queued_lt : ∀ j ∈ s.state.queued, j.id < s.next
  queued_new : ∀ j ∈ s.state.queued, j.id ∉ s.started
  started_lt : ∀ i ∈ s.started, i < s.next
  started : s.started.Nodup

theorem Base.init : Base Sys.init := by
  constructor <;> simp [Sys.init]

theorem Base.step {s : Sys} (cfg : Config) (e : Event) (h : Base s) : Base (e.apply cfg s) := by
  cases e with
  | submit session path engine =>
    simp only [Event.apply, JobQueue.submit]
    split
    next st hst =>
      split at hst
      next =>
        injection hst with hst; subst hst
        exact {
          sessions := h.sessions
          queued_ids := by
            rw [List.map_append, List.nodup_append]
            refine ⟨h.queued_ids, by simp, ?_⟩
            intro a ha b hb
            obtain ⟨j, hj, rfl⟩ := List.mem_map.mp ha
            have := h.queued_lt j hj
            simp at hb; omega
          queued_lt := fun j hj => by
            rcases List.mem_append.mp hj with hj | hj
            · exact Nat.lt_succ_of_lt (h.queued_lt j hj)
            · simp at hj; subst hj; exact Nat.lt_succ_self _
          queued_new := fun j hj => by
            rcases List.mem_append.mp hj with hj | hj
            · exact h.queued_new j hj
            · simp at hj; subst hj
              exact fun hm => Nat.lt_irrefl _ (h.started_lt _ hm)
          started_lt := fun i hi => Nat.lt_succ_of_lt (h.started_lt i hi)
          started := h.started }
      next => cases hst
    next => exact h
  | start r =>
    simp only [Event.apply, startNext]
    split
    next j st hst =>
      obtain ⟨j', hp, he⟩ := Option.map_eq_some_iff.mp hst
      injection he with h1 h2; subst h1; subst h2
      obtain ⟨hq, hs⟩ := pick_candidate hp
      simp only [startable, Bool.and_eq_true, Bool.not_eq_true', List.any_eq_false,
        beq_iff_eq] at hs
      exact {
        sessions := by
          simp only [List.map_cons, List.nodup_cons]
          refine ⟨?_, h.sessions⟩
          intro hm
          obtain ⟨r, hr, he⟩ := List.mem_map.mp hm
          exact hs.1.2 r hr he
        queued_ids := h.queued_ids.sublist (List.filter_sublist.map _)
        queued_lt := fun x hx => h.queued_lt x (List.mem_filter.mp hx).1
        queued_new := fun x hx => by
          obtain ⟨hx, hne⟩ := List.mem_filter.mp hx
          simp only [List.mem_cons, not_or]
          exact ⟨by simpa using hne, h.queued_new x hx⟩
        started_lt := fun i hi => by
          rcases List.mem_cons.mp hi with rfl | hi
          · exact h.queued_lt _ hq
          · exact h.started_lt i hi
        started := List.nodup_cons.mpr ⟨h.queued_new _ hq, h.started⟩ }
    next => exact h
  | cancel id =>
    exact {
      sessions := h.sessions
      queued_ids := h.queued_ids.sublist (List.filter_sublist.map _)
      queued_lt := fun x hx => h.queued_lt x (List.mem_filter.mp hx).1
      queued_new := fun x hx => h.queued_new x (List.mem_filter.mp hx).1
      started_lt := h.started_lt
      started := h.started }
  | finish id =>
    exact {
      sessions := h.sessions.sublist (List.filter_sublist.map _)
      queued_ids := h.queued_ids
      queued_lt := h.queued_lt
      queued_new := h.queued_new
      started_lt := h.started_lt
      started := h.started }

/--
A step leaves a queue running no more than before, or within its limit. So when a limit is lowered
below what already runs, the queue only drains until it is within the new limit.
-/
theorem running_step (cfg : Config) (e : Event) (s : Sys) (p : Path) :
    count p (e.apply cfg s).state.running ≤ count p s.state.running ∨
      Within (cfg p).maxRunning (count p (e.apply cfg s).state.running) := by
  cases e with
  | submit session path engine =>
    left
    simp only [Event.apply, JobQueue.submit]
    split
    next st hst =>
      split at hst
      next => injection hst with hst; subst hst; exact Nat.le_refl _
      next => cases hst
    next => exact Nat.le_refl _
  | start r =>
    simp only [Event.apply, startNext]
    split
    next j st hst =>
      obtain ⟨j', hp, he⟩ := Option.map_eq_some_iff.mp hst
      injection he with h1 h2; subst h1; subst h2
      obtain ⟨-, hs⟩ := pick_candidate hp
      simp only [startable, Bool.and_eq_true] at hs
      cases hu : under p j' with
      | false => left; simp [count, hu]
      | true =>
        right
        have := Within.of_fits (List.all_eq_true.mp hs.1.1 p (mem_ancestors hu))
        simpa [count, List.countP_cons, hu] using this
    next => exact .inl (Nat.le_refl _)
  | cancel id => exact .inl (Nat.le_refl _)
  | finish id => exact .inl (count_filter_le _ _ _)

/-- A started job's engine is within its limit, whatever it runs outside this tree. -/
theorem startNext_engine {cfg : Config} {eng : Engines} {s s' : State} {j : Job}
    (h : startNext cfg eng s = some (j, s')) :
    Within (eng.limit j.engine) (eng.load s'.running j.engine) := by
  obtain ⟨j', hp, he⟩ := Option.map_eq_some_iff.mp h
  injection he with h1 h2; subst h1; subst h2
  obtain ⟨-, hs⟩ := pick_candidate hp
  simp only [startable, Engines.hasRoom, Bool.and_eq_true] at hs
  have := Within.of_fits hs.2.1
  simpa [Engines.load, List.countP_cons, Nat.add_assoc] using this

/-- A started job's engine had what it needs. -/
theorem startNext_supplies {cfg : Config} {eng : Engines} {s s' : State} {j : Job}
    (h : startNext cfg eng s = some (j, s')) : eng.supplies s.running j.engine = true := by
  obtain ⟨j', hp, he⟩ := Option.map_eq_some_iff.mp h
  injection he with h1 h2; subst h1; subst h2
  obtain ⟨-, hs⟩ := pick_candidate hp
  simp only [startable, Engines.hasRoom, Bool.and_eq_true] at hs
  exact hs.2.2

/-- Without memory left in the server's process, a job that needs some starts only when no other one
holds any: a job of the cluster doesn't start beside one of the server, nor the reverse. -/
theorem startNext_memory {cfg : Config} {eng : Engines} {s s' : State} {j : Job}
    (h : startNext cfg eng s = some (j, s'))
    (hl : j.engine = serverEngine ∨ j.engine = clusterEngine) (hm : eng.memory = false) :
    eng.hosted s.running = 0 := by
  have hs := startNext_supplies h
  rcases hl with hl | hl <;> simp [Engines.supplies, hl, hm] at hs
  · exact hs.1
  · exact hs.1.2

/-- While the machine's CPUs are busy, a job of the server's process starts only when none runs. -/
theorem startNext_cpu {cfg : Config} {eng : Engines} {s s' : State} {j : Job}
    (h : startNext cfg eng s = some (j, s')) (hl : j.engine = serverEngine)
    (hc : eng.cpu = false) : eng.load s.running serverEngine = 0 := by
  have hs := startNext_supplies h
  simp [Engines.supplies, hl, hc] at hs
  exact hs.2

/-- A job of the cluster starts only while a worker takes tasks, and while workers are short of
memory only when the cluster runs none. -/
theorem startNext_cluster {cfg : Config} {eng : Engines} {s s' : State} {j : Job}
    (h : startNext cfg eng s = some (j, s')) (hl : j.engine = clusterEngine) :
    eng.workers = true ∧
      (eng.workerMemory = false → eng.load s.running clusterEngine = 0) := by
  have hs := startNext_supplies h
  simp [Engines.supplies, hl] at hs
  exact ⟨hs.1.1, fun hw => by simpa [hw] using hs.2⟩

/-- Shortages never stop everything: with nothing running that holds memory, every engine has what
its jobs need, except a cluster without workers. -/
theorem supplies_idle (eng : Engines) (running : List Job) (e : Nat)
    (h : eng.hosted running = 0) (hw : e = clusterEngine → eng.workers = true) :
    eng.supplies running e = true := by
  have h0 : eng.load running serverEngine = 0 := by unfold Engines.hosted at h; omega
  have h1 : eng.load running clusterEngine = 0 := by unfold Engines.hosted at h; omega
  unfold Engines.supplies
  split
  · simp [h, h0]
  · split
    next he => simp [h, h1, hw he]
    next => rfl

/-- As `running_step`, for the waiting jobs. -/
theorem queued_step (cfg : Config) (e : Event) (s : Sys) (p : Path) :
    count p (e.apply cfg s).state.queued ≤ count p s.state.queued ∨
      Within (cfg p).maxQueued (count p (e.apply cfg s).state.queued) := by
  cases e with
  | submit session path engine =>
    simp only [Event.apply, JobQueue.submit]
    split
    next st hst =>
      split at hst
      next hr =>
        injection hst with hst; subst hst
        cases hu : under p ⟨s.next, session, path, engine⟩ with
        | false => left; simp [count, List.countP_append, hu]
        | true =>
          right
          have := Within.of_fits (List.all_eq_true.mp hr p (mem_ancestors hu))
          simpa [count, List.countP_append, List.countP_cons, hu] using this
      next => cases hst
    next => exact .inl (Nat.le_refl _)
  | start r =>
    left
    simp only [Event.apply, startNext]
    split
    next j st hst =>
      obtain ⟨j', -, he⟩ := Option.map_eq_some_iff.mp hst
      injection he with h1 h2; subst h1; subst h2
      exact count_filter_le _ _ _
    next => exact Nat.le_refl _
  | cancel id => exact .inl (count_filter_le _ _ _)
  | finish id => exact .inl (Nat.le_refl _)

/-- The systems reached when the limits may change before every step. -/
inductive ReachableAny : Sys → Prop where
  | init : ReachableAny Sys.init
  | step {s : Sys} (cfg : Config) (e : Event) : ReachableAny s → ReachableAny (e.apply cfg s)

theorem ReachableAny.base {s : Sys} (h : ReachableAny s) : Base s := by
  induction h with
  | init => exact Base.init
  | step cfg e _ ih => exact ih.step cfg e

theorem Reachable.any {cfg : Config} {s : Sys} (h : Reachable cfg s) : ReachableAny s := by
  induction h with
  | init => exact .init
  | step e _ ih => exact .step cfg e ih

/-- While the limits stay as they are, no queue, at any level, ever runs more jobs than its limit. -/
theorem never_over_limit {cfg : Config} {s : Sys} (h : Reachable cfg s) (p : Path) :
    Within (cfg p).maxRunning (count p s.state.running) := by
  induction h with
  | init => simp [Sys.init, count, Within]
  | step e _ ih => exact (running_step cfg e _ p).elim (ih.mono ·) id

/-- Nor does it hold more waiting jobs than its limit. -/
theorem never_over_queued {cfg : Config} {s : Sys} (h : Reachable cfg s) (p : Path) :
    Within (cfg p).maxQueued (count p s.state.queued) := by
  induction h with
  | init => simp [Sys.init, count, Within]
  | step e _ ih => exact (queued_step cfg e _ p).elim (ih.mono ·) id

/-- No job is started twice, whatever happens to the limits. -/
theorem started_once {s : Sys} (h : ReachableAny s) : s.started.Nodup := h.base.started

/-- Two running jobs never share a session. -/
theorem one_per_session {s : Sys} (h : ReachableAny s) :
    (s.state.running.map (·.session)).Nodup := h.base.sessions

end Wvlet.JobQueue
