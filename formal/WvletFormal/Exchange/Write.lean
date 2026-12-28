/-
Licensed under the Apache License, Version 2.0.

Distributed writes (`design/distributed.md`, Distributed writes): the tasks of a write stage write
data files, and the coordinator publishes them in one commit of the target.

- Attempts are numbered in the order they start, over every run of the query. An attempt writes
  its files one at a time, each named by its task, its number, and a part number. How many files it
  writes is its own choice, so two attempts of a task may cut the same rows into different files.
- An attempt that finished commits with its file list; the first one of its task wins. The
  coordinator keeps the list, so losing the worker afterwards changes nothing.
- `rerun` starts the query over: the attempts started before it (below `floor`) can't commit.
- The target is a log of commits, by this write (`mine`) and by other writers. An append lands on
  any version. A replace lands only when nothing was committed since `begin` read the version.
- A commit's answer can be lost, whether it landed or not (`unknown`). A commit request whose
  answer was lost is assumed not to land after the next look at the target.
- Any attempt may keep writing at any time, also after the query failed or was cleaned up.

The guarantees are at the end of the file, and `Necessity` shows that each rule is needed.
Not modeled: a target's own cleanup of old files that no commit names, which must spare the files of
a running write by their age. `WriteTakeover.lean` has a coordinator that is replaced in the middle of a
write.
-/
import WvletFormal.Exchange.Recovery

namespace Wvlet.Exchange.Write

open Wvlet.Exchange (update getElem?_update)
open Wvlet.Exchange.Recovery (markerOf markerOf_append_none)

/-- What the commit does to the target's rows: `append to`, or `save to` and CTAS. -/
inductive Mode where
  | append
  | replace
  deriving DecidableEq, Repr

def Mode.name : Mode → String
  | .append => "append"
  | .replace => "replace"

/-- The shipping rules are all on; each flag off is a broken variant for `Necessity`. -/
structure Config where
  tasks : Nat
  mode : Mode
  /-- A file name holds its attempt's number. -/
  attemptNames : Bool := true
  /-- The commit names the files of committed attempts, not every file written. -/
  committedOnly : Bool := true
  /-- A cleanup keeps the files while it is unknown whether the commit landed. -/
  guardedCleanup : Bool := true
  /-- A commit whose answer was lost is looked up in the target before it is sent again. -/
  checkLanded : Bool := true
  deriving DecidableEq, Repr

/-- A data file's name. -/
structure File where
  task : Nat
  attempt : Nat
  part : Nat
  deriving DecidableEq, Repr

/-- An attempt; its number is its index in `Sys.runs`. -/
structure Run where
  task : Nat
  alive : Bool
  /-- How many files it wrote. -/
  files : Nat
  /-- It reported its files, and writes no more. -/
  done : Bool
  deriving DecidableEq, Repr

/-- A commit in the target's log. -/
inductive Commit where
  | other (replaces : Bool)
  | mine (files : List File)
  deriving DecidableEq, Repr

def Commit.isMine : Commit → Bool
  | .mine _ => true
  | .other _ => false

inductive Phase where
  /-- Tasks run; a failure or a cancel ends the write. -/
  | running
  /-- Every task committed, and the target's version was read. -/
  | publishing
  /-- A commit was sent, and its answer was lost. -/
  | unknown
  | published
  | failed
  deriving DecidableEq, Repr

def Phase.name : Phase → String
  | .running => "running"
  | .publishing => "publishing"
  | .unknown => "unknown"
  | .published => "published"
  | .failed => "failed"

structure Sys where
  phase : Phase
  runs : List Run
  /-- Attempts below this number belong to an earlier run of the query. -/
  floor : Nat
  /-- (task, (attempt, number of files)) of the committed attempts. -/
  markers : List (Nat × (Nat × Nat))
  /-- The files that exist, each with the attempt that wrote its content. -/
  store : List (File × Nat)
  /-- The target's commits. -/
  log : List Commit
  /-- The target's version when publishing began. -/
  base : Option Nat
  deriving DecidableEq, Repr

def Sys.init : Sys := ⟨.running, [], 0, [], [], [], none⟩

def Sys.marker (s : Sys) (t : Nat) : Option (Nat × Nat) := markerOf s.markers t

def Config.file (c : Config) (task attempt part : Nat) : File :=
  ⟨task, if c.attemptNames then attempt else 0, part⟩

/-- The files the commit names. -/
def Sys.manifest (c : Config) (s : Sys) : List File :=
  if c.committedOnly then
    (List.range c.tasks).flatMap fun t =>
      match s.marker t with
      | some m => (List.range m.2).map (c.file t m.1)
      | none => []
  else s.store.map (·.1)

/-- Whether this write's commit is in the target. -/
def Sys.landed (s : Sys) : Bool := s.log.any Commit.isMine

def Sys.allCommitted (c : Config) (s : Sys) : Bool :=
  (List.range c.tasks).all fun t => (s.marker t).isSome

/-- Whether a cleanup keeps file `f`. -/
def Sys.keeps (c : Config) (s : Sys) (f : File) : Bool :=
  match s.phase with
  | .published => (s.manifest c).contains f
  | .failed => false
  | .unknown => c.guardedCleanup && s.floor ≤ f.attempt
  | _ => s.floor ≤ f.attempt

/-- What happens to a commit request. -/
inductive Outcome where
  | answered
  /-- The target took it (or refused it), but its answer was lost. -/
  | answerLost
  /-- It never reached the target. -/
  | requestLost
  /-- The target answered that it can't take it (no access, or the table is gone). -/
  | refused
  deriving DecidableEq, Repr

def Outcome.name : Outcome → String
  | .answered => "answered"
  | .answerLost => "answerLost"
  | .requestLost => "requestLost"
  | .refused => "refused"

inductive Event where
  /-- The coordinator leases a new attempt of task `t`, which hasn't committed. -/
  | start (t : Nat)
  /-- Attempt `r` writes its next file. -/
  | write (r : Nat)
  /-- Attempt `r` reports its files; accepted when it is its task's (or already was). -/
  | commit (r : Nat)
  /-- The worker running attempt `r` is lost. -/
  | lose (r : Nat)
  /-- The query starts over. -/
  | rerun
  /-- The query failed or was cancelled. -/
  | fail
  /-- Another writer commits to the target. -/
  | other (replaces : Bool)
  /-- Every task committed: the coordinator reads the target's version. -/
  | begin
  /-- The coordinator sends the commit, or finds that an earlier request landed. -/
  | publish (o : Outcome)
  /-- The coordinator deletes the files that no commit of this write can name. -/
  | cleanup
  deriving DecidableEq, Repr

/-- Apply an event: whether it was accepted, and the state after it. -/
def Event.apply (c : Config) (e : Event) (s : Sys) : Bool × Sys :=
  match e with
  | .start t =>
    if s.phase = .running ∧ t < c.tasks ∧ s.marker t = none then
      (true, { s with runs := s.runs ++ [⟨t, true, 0, false⟩] })
    else (false, s)
  | .write r =>
    match s.runs[r]? with
    | some x =>
      if x.alive ∧ x.done = false then
        let f := c.file x.task r x.files
        (true, { s with
          runs := update s.runs r fun y => { y with files := y.files + 1 }
          store := s.store.filter (·.1 ≠ f) ++ [(f, r)] })
      else (false, s)
    | none => (false, s)
  | .commit r =>
    match s.runs[r]? with
    | some x =>
      if x.alive then
        let s' := { s with runs := update s.runs r fun y => { y with done := true } }
        if s.phase = .running ∧ s.floor ≤ r ∧ s.marker x.task = none then
          (true, { s' with markers := s.markers ++ [(x.task, (r, x.files))] })
        else ((s.marker x.task).any (·.1 = r), s')
      else (false, s)
    | none => (false, s)
  | .lose r =>
    if r < s.runs.length then
      (true, { s with runs := update s.runs r fun y => { y with alive := false } })
    else (false, s)
  | .rerun =>
    if s.phase = .running then (true, { s with floor := s.runs.length, markers := [] })
    else (false, s)
  | .fail => if s.phase = .running then (true, { s with phase := .failed }) else (false, s)
  | .other replaces => (true, { s with log := s.log ++ [.other replaces] })
  | .begin =>
    if s.phase = .running ∧ s.allCommitted c = true then
      (true, { s with phase := .publishing, base := some s.log.length })
    else (false, s)
  | .publish o =>
    if s.phase = .publishing ∨ s.phase = .unknown then
      if c.checkLanded = true ∧ s.landed = true then (true, { s with phase := .published })
      else if o = .refused then (true, { s with phase := .failed })
      else if o = .requestLost then (true, { s with phase := .unknown })
      else if c.mode = .replace ∧ s.base ≠ some s.log.length then
        (true, { s with phase := if o = .answered then .failed else .unknown })
      else
        (true, { s with
          log := s.log ++ [.mine (s.manifest c)]
          phase := if o = .answered then .published else .unknown })
    else (false, s)
  | .cleanup => (true, { s with store := s.store.filter fun p => s.keeps c p.1 })

def Event.step (c : Config) (e : Event) (s : Sys) : Sys := (e.apply c s).2

def run (c : Config) (events : List Event) : Sys := events.foldl (fun s e => e.step c s) Sys.init

inductive Reachable (c : Config) : Sys → Prop where
  | init : Reachable c Sys.init
  | step {s : Sys} (e : Event) : Reachable c s → Reachable c (e.step c s)

/-- The shipping configuration. -/
def Config.Shipping (c : Config) : Prop :=
  c.attemptNames = true ∧ c.committedOnly = true ∧ c.guardedCleanup = true ∧ c.checkLanded = true

/-- What a reader of the target sees: the entries since the last replace. -/
inductive Entry where
  | other
  | file (f : File)
  deriving DecidableEq, Repr

def view (m : Mode) (log : List Commit) : List Entry :=
  log.foldl (init := []) fun v e =>
    match e with
    | .other true => [.other]
    | .other false => v ++ [.other]
    | .mine fs => (if m = .replace then [] else v) ++ fs.map .file

/-! ## Lemmas -/

theorem mem_manifest {c : Config} (hc : c.Shipping) {s : Sys} {f : File} :
    f ∈ s.manifest c ↔ f.task < c.tasks ∧ ∃ n, s.marker f.task = some (f.attempt, n) ∧ f.part < n := by
  obtain ⟨h1, h2, _, _⟩ := hc
  simp only [Sys.manifest, h2, ite_true, List.mem_flatMap, List.mem_range]
  constructor
  · rintro ⟨t, ht, hf⟩
    cases hm : s.marker t with
    | none => simp [hm] at hf
    | some m =>
      simp only [hm, List.mem_map, List.mem_range, Config.file, h1, ite_true] at hf
      obtain ⟨k, hk, rfl⟩ := hf
      exact ⟨ht, m.2, hm, hk⟩
  · rintro ⟨ht, n, hm, hk⟩
    refine ⟨f.task, ht, ?_⟩
    simp only [hm, List.mem_map, List.mem_range, Config.file, h1, ite_true]
    exact ⟨f.part, hk, rfl⟩

theorem landed_iff (s : Sys) : s.landed = true ↔ 0 < s.log.countP Commit.isMine := by
  simp [Sys.landed, List.any_eq_true, List.countP_pos_iff]

theorem isMine_of_mem {l : List Commit} {fs : List File} (h : .mine fs ∈ l) :
    0 < l.countP Commit.isMine := List.countP_pos_iff.mpr ⟨_, h, rfl⟩

/-! ## The invariant -/

/-- Phases in which any attempt of the current run may still be named by the commit. -/
def Phase.isOpen : Phase → Bool
  | .running | .publishing | .unknown => true
  | _ => false

/-- Phases after `begin`. -/
def Phase.isBegun : Phase → Bool
  | .publishing | .unknown | .published => true
  | _ => false

structure Inv (c : Config) (s : Sys) : Prop where
  marked : ∀ t a n, s.marker t = some (a, n) →
    s.floor ≤ a ∧ ∃ x, s.runs[a]? = some x ∧ x.task = t ∧ x.files = n ∧ x.done = true
  kept : s.phase.isOpen = true → ∀ (r : Nat) x, s.runs[r]? = some x → s.floor ≤ r →
    ∀ k < x.files, ((⟨x.task, r, k⟩ : File), r) ∈ s.store
  /-- An attempt's name holds only what that attempt wrote. -/
  owned : ∀ p ∈ s.store, p.1.attempt = p.2
  /-- The files the commit named, once the other attempts' files may be gone. -/
  readable : s.phase = .published → ∀ f ∈ s.manifest c, (f, f.attempt) ∈ s.store
  begun : s.phase.isBegun = true → s.allCommitted c = true
  mine : ∀ fs, .mine fs ∈ s.log →
    (s.phase = .unknown ∨ s.phase = .published) ∧ fs = s.manifest c
  once : s.log.countP Commit.isMine ≤ 1
  landed : s.phase = .published → s.landed = true
  based : c.mode = .replace → ∀ (i : Nat) fs, s.log[i]? = some (.mine fs) → s.base = some i

theorem Inv.init (c : Config) : Inv c Sys.init := by
  constructor <;> simp [Sys.init, Sys.marker, markerOf, Phase.isBegun]

theorem Inv.unlanded {c : Config} {s : Sys} (h : Inv c s) (h1 : s.phase ≠ .unknown)
    (h2 : s.phase ≠ .published) (fs : List File) : .mine fs ∉ s.log := fun hm =>
  (h.mine fs hm).1.elim h1 h2

/-- While the commit isn't published, the files it would name are all in the store. -/
theorem Inv.stored {c : Config} (hc : c.Shipping) {s : Sys} (h : Inv c s)
    (ho : s.phase.isOpen = true) : ∀ f ∈ s.manifest c, (f, f.attempt) ∈ s.store := by
  intro f hf
  obtain ⟨_, n, hm, hk⟩ := (mem_manifest hc).mp hf
  obtain ⟨hfl, x, hx, ht, hn, _⟩ := h.marked _ _ _ hm
  have := h.kept ho f.attempt x hx hfl f.part (hn ▸ hk)
  rw [ht] at this
  exact this

theorem manifest_congr {c : Config} (hc : c.Shipping) {s s' : Sys} (h : s'.markers = s.markers) :
    s'.manifest c = s.manifest c := by
  simp [Sys.manifest, hc.2.1, Sys.marker, h]

/-- A step that changes only runs, keeping each run's task and files, and never undoing `done`. -/
theorem Inv.updateRun {c : Config} {s : Sys} (h : Inv c s) (r : Nat) (f : Run → Run)
    (ht : ∀ x, (f x).task = x.task) (hn : ∀ x, (f x).files = x.files)
    (hd : ∀ x, x.done = true → (f x).done = true) :
    Inv c { s with runs := update s.runs r f } where
  marked := by
    intro t a n hm
    obtain ⟨hfl, x, hx, h1, h2, h3⟩ := h.marked t a n hm
    refine ⟨hfl, ?_⟩
    simp only [getElem?_update]
    split
    · exact ⟨f x, by simp [hx], (ht x).trans h1, (hn x).trans h2, hd x h3⟩
    · exact ⟨x, hx, h1, h2, h3⟩
  kept := by
    intro ho i y hy hfl k hk
    simp only [getElem?_update] at hy
    split at hy
    · cases hx : s.runs[i]? with
      | none => simp [hx] at hy
      | some x =>
        simp only [hx, Option.map_some, Option.some.injEq] at hy
        subst hy
        rw [ht]
        exact h.kept ho i x hx hfl k (hn x ▸ hk)
    · exact h.kept ho i y hy hfl k hk
  owned := h.owned
  readable := h.readable
  begun := h.begun
  mine := h.mine
  once := h.once
  landed := h.landed
  based := h.based

theorem Inv.step {c : Config} (hc : c.Shipping) {s : Sys} (e : Event) (h : Inv c s) :
    Inv c (e.step c s) := by
  have hnames := hc.1
  have hguard := hc.2.2.1
  have hcheck := hc.2.2.2
  cases e with
  | start t =>
    simp only [Event.step, Event.apply]
    split
    · exact { h with
        marked := by
          intro t' a n hm
          obtain ⟨hfl, x, hx, hr⟩ := h.marked t' a n hm
          exact ⟨hfl, x, by
            simp only
            rw [List.getElem?_append_left (List.getElem?_eq_some_iff.mp hx).1]; exact hx, hr⟩
        kept := by
          intro ho i y hy hfl k hk
          simp only [List.getElem?_append] at hy
          split at hy
          · exact h.kept ho i y hy hfl k hk
          · rw [List.getElem?_singleton] at hy
            split at hy
            · simp only [Option.some.injEq] at hy; subst hy; simp at hk
            · cases hy }
    · exact h
  | write r =>
    simp only [Event.step, Event.apply]
    split
    · next x hx =>
      split
      · next hw =>
        have hstore : ∀ p ∈ s.store, p.1.attempt = p.2 →
            p ∈ s.store.filter (·.1 ≠ c.file x.task r x.files) ++ [(c.file x.task r x.files, r)] := by
          intro p hp hpo
          by_cases he : p.1 = c.file x.task r x.files
          · refine List.mem_append_right _ (List.mem_singleton.mpr ?_)
            have : p.2 = r := by rw [← hpo, he]; simp [Config.file, hnames]
            exact Prod.ext he this
          · exact List.mem_append_left _ (List.mem_filter.mpr ⟨hp, by simpa using he⟩)
        exact { h with
          marked := by
            intro t a n hm
            obtain ⟨hfl, y, hy, h1, h2, h3⟩ := h.marked t a n hm
            refine ⟨hfl, y, ?_, h1, h2, h3⟩
            simp only [getElem?_update]
            split
            · next he => subst he; rw [hx] at hy; cases hy; simp [hw.2] at h3
            · exact hy
          kept := by
            intro ho i y hy hfl k hk
            simp only [getElem?_update] at hy
            split at hy
            · next he =>
              subst he
              simp only [hx, Option.map_some, Option.some.injEq] at hy
              subst hy
              simp only at hk ⊢
              by_cases hk' : k < x.files
              · exact hstore _ (h.kept ho _ x hx hfl k hk') rfl
              · have : k = x.files := by omega
                subst this
                exact List.mem_append_right _ (by simp [Config.file, hnames])
            · exact hstore _ (h.kept ho i y hy hfl k hk) rfl
          owned := by
            intro p hp
            rcases List.mem_append.mp hp with hp | hp
            · exact h.owned p (List.mem_filter.mp hp).1
            · simp only [List.mem_singleton] at hp; subst hp; simp [Config.file, hnames]
          readable := by
            intro hp f hf
            rw [manifest_congr hc (s := s) (by rfl)] at hf
            exact hstore _ (h.readable hp f hf) rfl
          mine := by
            intro fs hfs
            rw [manifest_congr hc (s := s) (by rfl)]
            exact h.mine fs hfs }
      · exact h
    · exact h
  | commit r =>
    simp only [Event.step, Event.apply]
    split
    · next x hx =>
      split
      · have hu := h.updateRun r (fun y => { y with done := true }) (fun _ => rfl) (fun _ => rfl)
          (fun _ _ => rfl)
        split
        · next hw =>
          obtain ⟨hp, hfl, hm⟩ := hw
          have hmk := fun u => markerOf_append_none s.markers x.task u (r, x.files) hm
          exact { hu with
            marked := by
              intro t a n hmt
              simp only [Sys.marker] at hmt
              rw [hmk] at hmt
              split at hmt
              · next he =>
                simp only [Option.some.injEq, Prod.mk.injEq] at hmt
                obtain ⟨rfl, rfl⟩ := hmt
                exact ⟨hfl, { x with done := true }, by simp [getElem?_update, hx], he.symm, rfl, rfl⟩
              · exact hu.marked t a n hmt
            readable := by simp [hp]
            begun := by simp [hp, Phase.isBegun]
            mine := fun fs hfs => absurd hfs (h.unlanded (by simp [hp]) (by simp [hp]) fs) }
        · exact hu
      · exact h
    · exact h
  | lose r =>
    simp only [Event.step, Event.apply]
    split
    · exact h.updateRun r _ (fun _ => rfl) (fun _ => rfl) (fun _ hd => hd)
    · exact h
  | rerun =>
    simp only [Event.step, Event.apply]
    split
    · next hp =>
      exact { h with
        marked := by simp [Sys.marker, markerOf]
        kept := by
          intro _ i y hy hfl
          have := (List.getElem?_eq_some_iff.mp hy).1
          simp only at hfl this
          omega
        readable := by simp [hp]
        begun := by simp [hp, Phase.isBegun]
        mine := fun fs hfs => absurd hfs (h.unlanded (by simp [hp]) (by simp [hp]) fs) }
    · exact h
  | fail =>
    simp only [Event.step, Event.apply]
    split
    · next hp =>
      exact { h with
        kept := by simp [Phase.isOpen]
        readable := by simp
        begun := by simp [Phase.isBegun]
        mine := fun fs hfs => absurd hfs (h.unlanded (by simp [hp]) (by simp [hp]) fs)
        landed := by simp }
    · exact h
  | other b =>
    simp only [Event.step, Event.apply]
    exact { h with
      mine := by
        intro fs hfs
        simp only [List.mem_append, List.mem_singleton, reduceCtorEq, or_false] at hfs
        exact h.mine fs hfs
      once := by simpa [List.countP_append, Commit.isMine] using h.once
      landed := by
        intro hp
        have := h.landed hp
        simp only [Sys.landed, List.any_append] at this ⊢
        simp [this]
      based := by
        intro hr i fs hi
        simp only [List.getElem?_append] at hi
        split at hi
        · exact h.based hr i fs hi
        · rw [List.getElem?_singleton] at hi
          split at hi <;> simp at hi }
  | begin =>
    simp only [Event.step, Event.apply]
    split
    · next hp =>
      have hno := fun fs => h.unlanded (by simp [hp.1]) (by simp [hp.1]) fs
      exact { h with
        kept := fun _ => h.kept (by simp [hp.1, Phase.isOpen])
        readable := by simp
        begun := fun _ => hp.2
        mine := fun fs hfs => absurd hfs (hno fs)
        landed := by simp
        based := fun _ i fs hi => absurd (List.mem_of_getElem? hi) (hno fs) }
    · exact h
  | publish o =>
    simp only [Event.step, Event.apply]
    split
    · next hp =>
      have hopen : s.phase.isOpen = true := by rcases hp with hp | hp <;> simp [hp, Phase.isOpen]
      have hbegun : s.phase.isBegun = true := by
        rcases hp with hp | hp <;> simp [hp, Phase.isBegun]
      split
      · next hl =>
        exact { h with
          kept := by simp [Phase.isOpen]
          readable := fun _ => h.stored hc hopen
          begun := fun _ => h.begun hbegun
          mine := fun fs hfs => ⟨.inr rfl, (h.mine fs hfs).2⟩
          landed := fun _ => hl.2 }
      · next hl =>
        have hno : ∀ fs, .mine fs ∉ s.log := by
          intro fs hfs
          exact hl ⟨hcheck, (landed_iff s).mpr (isMine_of_mem hfs)⟩
        have hzero : s.log.countP Commit.isMine = 0 := by
          have : ¬ 0 < s.log.countP Commit.isMine := fun hh => hl ⟨hcheck, (landed_iff s).mpr hh⟩
          omega
        split
        · exact { h with
            kept := by simp [Phase.isOpen]
            readable := by simp
            begun := by simp [Phase.isBegun]
            mine := fun fs hfs => absurd hfs (hno fs)
            landed := by simp }
        split
        · exact { h with
            kept := fun _ => h.kept hopen
            readable := by simp
            begun := fun _ => h.begun hbegun
            mine := fun fs hfs => absurd hfs (hno fs)
            landed := by simp }
        · split
          · exact { h with
              kept := fun _ => h.kept hopen
              readable := by simp; split <;> simp
              begun := fun _ => h.begun hbegun
              mine := fun fs hfs => absurd hfs (hno fs)
              landed := by simp; split <;> simp }
          · next hb =>
            exact { h with
              kept := fun _ => h.kept hopen
              readable := fun _ => h.stored hc hopen
              begun := fun _ => h.begun hbegun
              mine := by
                intro fs hfs
                refine ⟨by simp only; split <;> simp, ?_⟩
                simp only [List.mem_append, List.mem_singleton, Commit.mine.injEq] at hfs
                rcases hfs with hfs | hfs
                · exact absurd hfs (hno fs)
                · exact hfs
              once := by simp [List.countP_append, hzero, Commit.isMine]
              landed := fun _ => by simp [Sys.landed, Commit.isMine]
              based := by
                intro hr i fs hi
                have hb' : s.base = some s.log.length := by
                  by_cases hbb : s.base = some s.log.length
                  · exact hbb
                  · exact absurd ⟨hr, hbb⟩ hb
                simp only [List.getElem?_append] at hi
                split at hi
                · exact absurd (List.mem_of_getElem? hi) (hno fs)
                · rw [List.getElem?_singleton] at hi
                  split at hi
                  · next hge hi0 => simp only [hb']; congr 1; omega
                  · cases hi }
    · exact h
  | cleanup =>
    simp only [Event.step, Event.apply]
    exact { h with
      kept := by
        intro ho i y hy hfl k hk
        refine List.mem_filter.mpr ⟨h.kept ho i y hy hfl k hk, ?_⟩
        simp only at ho hfl
        cases hp : s.phase <;> simp [hp, Phase.isOpen] at ho <;>
          simp [Sys.keeps, hp, hguard, hfl]
      owned := fun p hp => h.owned p (List.mem_filter.mp hp).1
      readable := by
        intro hp f hf
        rw [manifest_congr hc (s := s) (by rfl)] at hf
        refine List.mem_filter.mpr ⟨h.readable hp f hf, ?_⟩
        simp only at hp
        simp [Sys.keeps, hp, hf]
      mine := by
        intro fs hfs
        rw [manifest_congr hc (s := s) (by rfl)]
        exact h.mine fs hfs }

/-! ## Guarantees -/

variable {c : Config} {s : Sys}

theorem Reachable.inv (hc : c.Shipping) (h : Reachable c s) : Inv c s := by
  induction h with
  | init => exact Inv.init c
  | step e _ ih => exact ih.step hc e

/-- The target takes at most one commit of the write, however often the coordinator sent it. -/
theorem at_most_once (hc : c.Shipping) (h : Reachable c s) :
    s.log.countP Commit.isMine ≤ 1 := (h.inv hc).once

/-- The commit names, for every task, all the files of its one committed attempt and no others. -/
theorem one_attempt_per_task (hc : c.Shipping) (h : Reachable c s) {fs : List File}
    (hm : .mine fs ∈ s.log) : ∀ t < c.tasks, ∃ a n, s.marker t = some (a, n) ∧
      ∀ f : File, f.task = t → (f ∈ fs ↔ f.attempt = a ∧ f.part < n) := by
  intro t ht
  have hi := h.inv hc
  obtain ⟨hp, rfl⟩ := hi.mine fs hm
  have hall := hi.begun (by rcases hp with hp | hp <;> simp [hp, Phase.isBegun])
  have hs := List.all_eq_true.mp hall t (List.mem_range.mpr ht)
  obtain ⟨⟨a, n⟩, hmk⟩ := Option.isSome_iff_exists.mp hs
  refine ⟨a, n, hmk, ?_⟩
  rintro f rfl
  rw [mem_manifest hc, hmk]
  constructor
  · rintro ⟨_, n', he, hk⟩
    simp only [Option.some.injEq, Prod.mk.injEq] at he
    exact ⟨he.1.symm, he.2 ▸ hk⟩
  · rintro ⟨rfl, hk⟩
    exact ⟨ht, n, rfl, hk⟩

/-- Every file the commit names exists, and holds what the attempt in its name wrote: no late
attempt and no cleanup changes a file a reader of the target opens. -/
theorem committed_readable (hc : c.Shipping) (h : Reachable c s) {fs : List File}
    (hm : .mine fs ∈ s.log) :
    ∀ f ∈ fs, (f, f.attempt) ∈ s.store ∧ ∀ w, (f, w) ∈ s.store → w = f.attempt := by
  have hi := h.inv hc
  obtain ⟨hp, rfl⟩ := hi.mine fs hm
  intro f hf
  refine ⟨?_, fun w hw => (hi.owned _ hw).symm⟩
  rcases hp with hp | hp
  · exact hi.stored hc (by simp [hp, Phase.isOpen]) f hf
  · exact hi.readable hp f hf

/-- A write that reports success is in the target. -/
theorem published_landed (hc : c.Shipping) (h : Reachable c s) (hp : s.phase = .published) :
    ∃ fs, .mine fs ∈ s.log := by
  have := (h.inv hc).landed hp
  simp only [Sys.landed, List.any_eq_true] at this
  obtain ⟨x, hx, hm⟩ := this
  cases x with
  | mine fs => exact ⟨fs, hx⟩
  | other => simp [Commit.isMine] at hm

/-- A failed or cancelled write is not in the target. -/
theorem failed_unchanged (hc : c.Shipping) (h : Reachable c s) (hp : s.phase = .failed)
    (fs : List File) : .mine fs ∉ s.log :=
  (h.inv hc).unlanded (by simp [hp]) (by simp [hp]) fs

/-- A cleanup after a failure leaves no file. -/
theorem failed_cleanup (hp : s.phase = .failed) : (Event.cleanup.step c s).store = [] := by
  simp [Event.step, Event.apply, Sys.keeps, hp]

/-- A replace never drops another writer's commit it didn't see: nothing was committed between the
version read when publishing began and the write's commit. -/
theorem replace_sees_base (hc : c.Shipping) (h : Reachable c s) (hr : c.mode = .replace)
    {i : Nat} {fs : List File} (hi : s.log[i]? = some (.mine fs)) : s.base = some i :=
  (h.inv hc).based hr i fs hi

/-! ## Necessity: each rule is needed -/

namespace Necessity

open Wvlet.Exchange.Write

def append1 : Config := { tasks := 1, mode := .append }

/-- Two attempts write, the first is published, and the late one writes after that. -/
def lateRun : List Event :=
  [.start 0, .start 0, .write 0, .commit 0, .begin, .publish .answered, .write 1]

theorem shipping_late_write :
    (run append1 lateRun).log = [.mine [⟨0, 0, 0⟩]] ∧
      (run append1 lateRun).store = [(⟨0, 0, 0⟩, 0), (⟨0, 1, 0⟩, 1)] := by decide

/-- Without the attempt in the name, the late attempt overwrites a published file. -/
theorem shared_names_overwrite :
    (run { append1 with attemptNames := false } lateRun).log = [.mine [⟨0, 0, 0⟩]] ∧
      (run { append1 with attemptNames := false } lateRun).store = [(⟨0, 0, 0⟩, 1)] := by decide

/-- Both attempts of a task wrote their file before one of them committed. -/
def twoAttemptsRun : List Event :=
  [.start 0, .start 0, .write 0, .write 1, .commit 1, .begin, .publish .answered]

theorem shipping_one_attempt : (run append1 twoAttemptsRun).log = [.mine [⟨0, 1, 0⟩]] := by decide

/-- Publishing whatever is in the folder adds the task's rows twice. -/
theorem every_file_duplicates :
    (run { append1 with committedOnly := false } twoAttemptsRun).log =
      [.mine [⟨0, 0, 0⟩, ⟨0, 1, 0⟩]] := by decide

/-- The commit lands, its answer is lost, and a cleanup runs. -/
def lostAnswerCleanupRun : List Event :=
  [.start 0, .write 0, .commit 0, .begin, .publish .answerLost, .cleanup]

theorem shipping_keeps_unknown :
    (run append1 lostAnswerCleanupRun).store = [(⟨0, 0, 0⟩, 0)] := by decide

theorem unguarded_cleanup_loses_files :
    (run { append1 with guardedCleanup := false } lostAnswerCleanupRun).log =
        [.mine [⟨0, 0, 0⟩]] ∧
      (run { append1 with guardedCleanup := false } lostAnswerCleanupRun).store = [] := by decide

/-- The commit lands, its answer is lost, and the coordinator sends it again. -/
def resendRun : List Event :=
  [.start 0, .write 0, .commit 0, .begin, .publish .answerLost, .publish .answered]

theorem shipping_resend_once :
    (run append1 resendRun).log = [.mine [⟨0, 0, 0⟩]] ∧
      (run append1 resendRun).phase = .published := by decide

theorem blind_resend_duplicates :
    (run { append1 with checkLanded := false } resendRun).log =
      [.mine [⟨0, 0, 0⟩], .mine [⟨0, 0, 0⟩]] := by decide

/-- Another writer appends after the write began publishing. -/
def concurrentRun : List Event :=
  [.start 0, .write 0, .commit 0, .begin, .other false, .publish .answered]

theorem append_keeps_concurrent :
    view .append (run append1 concurrentRun).log = [.other, .file ⟨0, 0, 0⟩] := by decide

theorem replace_conflicts :
    (run { append1 with mode := .replace } concurrentRun).phase = .failed ∧
      view .replace (run { append1 with mode := .replace } concurrentRun).log = [.other] := by
  decide

end Necessity

end Wvlet.Exchange.Write
