/-
Licensed under the Apache License, Version 2.0.

Conformance traces of the admission model, replayed by `JobQueueConformanceTest` against
`JobQueues`, of the placement of tasks on machines, replayed against `TaskPlacement`, of the launches
of a pool, replayed against `MachineTasks`, and of the record model, replayed against `JobStore`.
-/
import WvletFormal.JobQueue.Admission
import WvletFormal.JobQueue.Launch
import WvletFormal.JobQueue.Placement
import WvletFormal.JobQueue.Record

namespace Wvlet.JobQueue.Traces

open Wvlet.JobQueue

private def jstr (s : String) : String := "\"" ++ s ++ "\""
private def jbool (b : Bool) : String := if b then "true" else "false"
private def jobj (fields : List (String × String)) : String :=
  "{" ++ ", ".intercalate (fields.map fun (k, v) => jstr k ++ ": " ++ v) ++ "}"
private def jarr (items : List String) : String := "[" ++ ", ".intercalate items ++ "]"
private def jlines (items : List String) : String :=
  "[\n" ++ ",\n".intercalate (items.map ("    " ++ ·)) ++ "\n  ]"

/-! ## Queue trees -/

/-- A named tree: its queues in definition order; the ones without a child queue take jobs. -/
structure Tree where
  name : String
  queues : List (Path × Limits)

def Tree.config (t : Tree) : Config := fun p =>
  ((t.queues.find? (·.1 == p)).map (·.2)).getD {}

def Tree.leaves (t : Tree) : List Path :=
  (t.queues.map (·.1)).filter fun p =>
    p != [] && !t.queues.any fun q => q.1.length == p.length + 1 && q.1.take p.length == p

def trees : List Tree := [
  ⟨"single", [([], { maxRunning := some 2, maxQueued := some 4 }), (["default"], {})]⟩,
  ⟨"weights", [
    ([], { maxRunning := some 4, maxQueued := some 12 }),
    (["a"], { weight := 3 }), (["b"], { weight := 1 }), (["c"], { weight := 2, maxQueued := some 2 })]⟩,
  ⟨"priorities", [
    ([], { maxRunning := some 3 }),
    (["high"], { priority := 1, maxRunning := some 2 }), (["low"], {}), (["low2"], { weight := 2 })]⟩,
  ⟨"nested", [
    ([], { maxRunning := some 5, maxQueued := some 14 }),
    (["interactive"], { maxRunning := some 3, weight := 2 }),
    (["batch"], { maxRunning := some 3, maxQueued := some 6 }),
    (["batch", "x"], { maxRunning := some 2, weight := 2 }),
    (["batch", "y"], { maxRunning := some 1, maxQueued := some 3 }),
    (["batch", "z"], {}),
    (["batch", "z", "u"], { priority := 1 }),
    (["batch", "z", "v"], { weight := 5 })]⟩]

/-! ## Runs -/

/-- A linear congruential generator, so the fixture is the same on every machine. -/
def nextRandom (r : Nat) : Nat := (r * 1103515245 + 12345) % 2147483648

/-- The remote engine 2 may run this many jobs; the remote engine 3 has no limit. -/
def engineLimit : Nat := 2

/-- Starts jobs until none can start, as the dispatcher does. -/
def dispatch (cfg : Config) (eng : Engines) : Nat → State → List Nat × State
  | 0, s => ([], s)
  | fuel + 1, s =>
    match startNext cfg eng s with
    | none => ([], s)
    | some (j, s') =>
      let (ids, s'') := dispatch cfg eng fuel s'
      (j.id :: ids, s'')

private def nth {α} (xs : List α) (n : Nat) : Option α := xs[n % (max xs.length 1)]?

/-- The tree with other limits for its `i`-th queue. -/
def Tree.withLimits (t : Tree) (i : Nat) (l : Limits) : Tree :=
  { t with queues := t.queues.zipIdx.map fun ((p, old), k) => (p, if k == i then l else old) }

private def jlimit (name : String) (l : Option Nat) : List (String × String) :=
  (l.map fun n => (name, toString n)).toList

private def jqueue (p : Path) (l : Limits) : List (String × String) :=
  [("path", jstr ("/".intercalate p))] ++ jlimit "maxRunning" l.maxRunning ++
    jlimit "maxQueued" l.maxQueued ++
    [("weight", toString l.weight), ("priority", toString l.priority)]

/-- One operation chosen by `r`, with the state, the id supply, and the tree after it. -/
def randomOp (t : Tree) (r : Nat) (s : State) (next : Nat) : String × State × Nat × Tree :=
  let kind := r / 65536 % 13
  let r1 := nextRandom r
  let r2 := nextRandom r1
  let choice := r1 / 65536
  let id (o : Option Job) : Nat := (o.map (·.id)).getD 9999
  if kind < 6 then
    let path := (nth t.leaves choice).getD []
    let session := r2 / 65536 % 9
    let engine := [0, 0, 1, 1, 2, 2, 3][r2 / 65536 / 9 % 7]!
    let common := [("op", jstr "submit"), ("queue", jstr ("/".intercalate path)),
      ("session", toString session), ("engine", toString engine)]
    match submit t.config ⟨next, session, path, engine⟩ s with
    | some s' => (jobj (common ++ [("id", toString next)]), s', next + 1, t)
    | none => (jobj common, s, next, t)
  else if kind < 9 then
    let c := r2 / 65536
    let eng : Engines := {
      limit := fun e => if e == 2 then some engineLimit else none
      memory := c % 5 != 0
      cpu := c / 5 % 5 != 0
      workers := c / 25 % 6 != 0
      workerMemory := c / 150 % 4 != 0 }
    let (ids, s') := dispatch t.config eng s.queued.length s
    (jobj [("op", jstr "dispatch"), ("memory", jbool eng.memory),
      ("cpu", jbool eng.cpu), ("workers", jbool eng.workers),
      ("workerMemory", jbool eng.workerMemory), ("started", jarr (ids.map toString))], s', next, t)
  else if kind < 11 then
    let i := id (nth s.running choice)
    (jobj [("op", jstr "finish"), ("id", toString i)], finish i s, next, t)
  else if kind < 12 then
    let i := id (nth s.queued choice)
    (jobj [("op", jstr "cancel"), ("id", toString i)], cancel i s, next, t)
  else
    let i := choice % (max t.queues.length 1)
    let c := r2 / 65536
    match t.queues[i]? with
    | none => (jobj [("op", jstr "cancel"), ("id", "9999")], s, next, t)
    | some (p, old) =>
      let l := { old with
        maxRunning := if c % 7 == 0 then none else some (c % 7 - 1)
        weight := c / 7 % 3 + 1 }
      (jobj ([("op", jstr "limits")] ++ jqueue p l), s, next, t.withLimits i l)

def randomRun (t : Tree) : Nat → Nat → State → Nat → List String
  | 0, _, _, _ => []
  | n + 1, r, s, next =>
    let (json, s', next', t') := randomOp t r s next
    json :: randomRun t' n (nextRandom (nextRandom (nextRandom r))) s' next'

def runsPerTree : Nat := 40
def opsPerRun : Nat := 40

def runTrace (treeIdx : Nat) (t : Tree) (i : Nat) : String :=
  let seed := nextRandom (treeIdx * 7919 + i * 104729 + 17)
  jobj [("tree", jstr t.name), ("ops", jarr (randomRun t opsPerRun seed ⟨[], []⟩ 0))]

def treeJson (t : Tree) : String :=
  jobj [("name", jstr t.name), ("queues", jarr (t.queues.map fun (p, l) => jobj (jqueue p l)))]

/-! ## Records -/

/-- The writes tried on a record of attempt 0: by that attempt and by a stale one. -/
def writes : List Write :=
  [0, 1].flatMap fun a => .start a :: .requeue a :: .resume a :: .launch a ::
    (JobState.all.filter (·.isFinished)).map (.finish a)

def writeJson : Write → List (String × String)
  | .start a => [("write", jstr "start"), ("attempt", toString a)]
  | .requeue a => [("write", jstr "requeue"), ("attempt", toString a)]
  | .resume a => [("write", jstr "resume"), ("attempt", toString a)]
  | .launch a => [("write", jstr "launch"), ("attempt", toString a)]
  | .finish a st => [("write", jstr "finish"), ("attempt", toString a), ("to", jstr st.name)]

/-- Every pair of writes on a queued job, then a restart: which applied, and the state after. -/
def recordTraces : List String :=
  writes.flatMap fun w1 => writes.map fun w2 =>
    let r0 : Record := ⟨.queued, 0⟩
    let (a1, r1) := w1.apply r0
    let (a2, r2) := w2.apply r1
    let step (w : Write) (applied : Bool) (r : Record) : String :=
      jobj (writeJson w ++ [("applied", jbool applied), ("state", jstr r.state.name)])
    jobj [("writes", jarr [step w1 a1 r1, step w2 a2 r2]),
      ("restarted", jstr (restart r2).state.name),
      ("restartedFlow", jstr (restartFlow r2).state.name),
      ("restartedTask", jstr (restartTask r2).state.name)]

/-! ## Tasks on machines -/

section
open Placement

/-- The last one is a pool -/
def machines : List Machine := [⟨20, 100, 10, 0⟩, ⟨20, 100, 0, 0⟩, ⟨8, 32, 4, 0⟩, ⟨8, 32, 0, 2⟩]

def machineOf (m : Nat) : Machine := (machines[m]?).getD ⟨0, 0, 0, 0⟩

private def jnats (ns : List Nat) : String := jarr (ns.map toString)

/-- The tasks that start until none can, with their machines. -/
def place (f : Fleet) : Nat → Placement.State → List Placed × Placement.State
  | 0, s => ([], s)
  | fuel + 1, s =>
    match Placement.startNext f s with
    | none => ([], s)
    | some (p, s') =>
      let (ps, s'') := place f fuel s'
      (p :: ps, s'')

/-- How long a task that needs its machine alone lets others pass. -/
def window : Nat := 10

def randomTaskOp (r : Nat) (s : Placement.State) (next now : Nat) : String × Placement.State × Nat :=
  let kind := r / 65536 % 12
  let r1 := nextRandom r
  let c1 := r1 / 65536
  let c2 := nextRandom r1 / 65536
  let id (o : Option Nat) : Nat := o.getD 9999
  if kind < 5 then
    let t : Task := {
      id := next
      cpus := [1, 2, 4, 6, 8, 16, 20, 24][c1 % 8]!
      memory := [1, 8, 16, 30, 60, 100][c1 / 8 % 6]!
      alone := c1 / 48 % 4 == 0
      bench := c1 / 48 % 4 == 1
      machines := [[0], [1], [2], [0, 1], [1, 0], [0, 1, 2], [3], [3], [2, 3]][c2 % 9]! }
    (jobj [("op", jstr "submit"), ("id", toString next), ("cpus", toString t.cpus),
      ("memory", toString t.memory), ("alone", jbool t.alone),
      ("bench", jbool t.bench), ("machines", jnats t.machines)],
      Placement.submit t s, next + 1)
  else if kind < 8 then
    let live := (List.range machines.length).filter fun m => c1 / 6 ^ m % 6 != 0
    let (ps, s') := place ⟨machineOf, live.contains, now, window⟩ s.waiting.length s
    (jobj [("op", jstr "dispatch"), ("now", toString now), ("live", jnats live),
      ("started", jarr (ps.map fun p => jnats [p.1.id, p.2]))], s', next)
  else if kind < 10 then
    let i := id ((nth s.running c1).map (·.1.id))
    (jobj [("op", jstr "remove"), ("id", toString i)], Placement.remove i s, next)
  else if kind < 11 then
    let i := id ((nth s.waiting c1).map (·.id))
    (jobj [("op", jstr "remove"), ("id", toString i)], Placement.remove i s, next)
  else
    let i := id ((nth s.running c1).map (·.1.id))
    (jobj [("op", jstr "giveBack"), ("id", toString i)], giveBack i s, next)

def randomTaskRun : Nat → Nat → Placement.State → Nat → List String
  | 0, _, _, _ => []
  | n + 1, r, s, next =>
    let (json, s', next') := randomTaskOp r s next (3 * (40 - n))
    json :: randomTaskRun n (nextRandom (nextRandom (nextRandom r))) s' next'

def taskRuns : List String :=
  (List.range 100).map fun i =>
    jarr (randomTaskRun 40 (nextRandom (i * 104729 + 31)) ⟨[], [], []⟩ 0)

def machineJson (m : Machine) : String :=
  jobj [("cpus", toString m.cpus), ("memory", toString m.memory),
    ("benchCores", toString m.benchCores), ("queriers", toString m.queriers)]

end

/-! ## Launches of a pool -/

section
open Launch

/-- In every other run, others can read the codes -/
def launchConfig (i : Nat) : Launch.Config :=
  { timeout := 300, maxLaunches := 3, exposed := i % 2 == 1 }

def phaseName : Phase → String
  | .waiting => "waiting"
  | .launching _ => "launching"
  | .running => "running"
  | .ended => "ended"

/-- One operation chosen by `r`, by one of three processes and any attempt up to the current one. -/
def randomLaunchOp (c : Launch.Config) (r now : Nat) (s : Launch.State) : List (String × String) × Launch.State × Nat :=
  let r1 := nextRandom r
  let a := r1 / 65536 % (s.attempt + 1)
  let p := nextRandom r1 / 65536 % 3
  -- Mostly of the current attempt
  let a := if r1 / 65536 / 64 % 3 == 0 then a else s.attempt
  match r / 65536 % 20 with
  | 15 | 16 | 17 | 18 | 19 =>
    let (accepted, s') := Launch.claim c now a p s
    ([("op", jstr "claim"), ("attempt", toString a), ("process", toString p),
      ("accepted", jbool accepted)], s', now)
  | 0 | 1 | 2 | 3 =>
    let (accepted, s') := Launch.start a p s
    ([("op", jstr "start"), ("attempt", toString a), ("process", toString p),
      ("accepted", jbool accepted)], s', now)
  | 4 | 5 | 6 => ([("op", jstr "failed"), ("attempt", toString a)], Launch.failed c a s, now)
  | 7 => ([("op", jstr "expire")], Launch.expire c (now + 301) s, now + 301)
  | 8 => ([("op", jstr "finish"), ("attempt", toString a)], Launch.finish a s, now)
  | 9 => ([("op", jstr "cancel")], Launch.cancel s, now)
  | 14 => ([("op", jstr "exited"), ("process", toString p)], Launch.exited p s, now)
  | 10 | 11 => ([("op", jstr "restart")], Launch.restart s, now)
  | _ => ([("op", jstr "launch")], Launch.launch c (now + 5) s, now + 5)

def randomLaunchRun (c : Launch.Config) : Nat → Nat → Nat → Launch.State → List String
  | 0, _, _, _ => []
  | n + 1, r, now, s =>
    let (op, s', now') := randomLaunchOp c r now s
    jobj (op ++ [("phase", jstr (phaseName s'.phase)), ("current", toString s'.attempt)]) ::
      randomLaunchRun c n (nextRandom (nextRandom (nextRandom r))) now' s'

/-- A task that was just submitted to a pool with room is launched at once. -/
def launchRuns : List String :=
  (List.range 300).map fun i =>
    jarr (randomLaunchRun (launchConfig i) 14 (nextRandom (i * 104729 + 7)) 0
      (Launch.launch (launchConfig i) 0 {}))

end

def fixture : String :=
  let runs := (trees.zipIdx).flatMap fun (t, k) => (List.range runsPerTree).map (runTrace k t)
  "{\n  " ++ jstr "engineLimit" ++ ": " ++ toString engineLimit ++ ",\n  " ++ jstr "trees" ++ ": " ++ jlines (trees.map treeJson) ++
    ",\n  " ++ jstr "runs" ++ ": " ++ jlines runs ++
    ",\n  " ++ jstr "records" ++ ": " ++ jlines recordTraces ++
    ",\n  " ++ jstr "machines" ++ ": " ++ jarr (machines.map machineJson) ++
    ",\n  " ++ jstr "window" ++ ": " ++ toString window ++
    ",\n  " ++ jstr "taskRuns" ++ ": " ++ jlines taskRuns ++
    ",\n  " ++ jstr "launchRuns" ++ ": " ++ jlines launchRuns ++ "\n}\n"

end Wvlet.JobQueue.Traces
