/-
Licensed under the Apache License, Version 2.0.

Model of one exchange edge of distributed execution (`design/distributed.md`): the attempts of
one producer task streaming the pages of one bucket to one consumer, with sequence-token pulls,
spill tiers, durability levels, lost producers and consumers, and first-commit-wins commits.

- Pages are numbered `0 .. pages - 1`. Attempt `a` produces page `s` with content `gen a s`; the
  design requires deterministic output (`Det`: every attempt produces the same content).
- An attempt holds its unacknowledged pages in memory (`mem`, at most `cap` pages) and in a spool
  (`spool`: local disk, or the object store under `durable`). The producer never blocks: a new
  page enters memory, and when memory is full the oldest memory page leaves it, as
  `ExchangeBuffer` does. `spill` moves every memory page out (`ExchangeBuffer.spillAll`).
- Write-behind is atomic with producing a page; the rule that an ack releases memory only after the
  copy is persisted is assumed, not modeled.
- `acked` is the highest token the consumer sent; a page produced below it is acknowledged as it
  is made and never enters memory.
- Under `none` (`Level.volatile`) a page goes to the spool only when it leaves memory, and an ack
  releases memory and spool below the token; `released` is the acked token capped at the pages
  produced. Under `local` and `durable` every page is also written behind to the spool, and an ack
  releases only memory.
- A lost attempt loses its memory, and its spool unless the spool is the object store. A fetch from
  a lost attempt answers *unknown*, except from the committed attempt under `durable`, whose output
  is read from the object store.
- A fetch carries a token `t ≤ next`: an older token is a retried or duplicate request. It acks the
  pages below `t` and answers the contiguous readable pages from `t`, at most `batch`. The consumer
  accepts a page only when its seq equals `next`, and skips any other.
-/
namespace Wvlet.Exchange

/-- Durability levels: `none`, `local`, and `durable` in the design. -/
inductive Level where
  | volatile
  | disk
  | durable
  deriving DecidableEq, Repr

def Level.name : Level → String
  | .volatile => "none"
  | .disk => "local"
  | .durable => "durable"

def Level.all : List Level := [.volatile, .disk, .durable]

structure Config where
  level : Level
  pages : Nat
  cap : Nat
  batch : Nat
  deriving Repr

/-- The state of one producer attempt. -/
structure Attempt where
  alive : Bool
  produced : Nat
  mem : List Nat
  spool : List Nat
  /-- Under `none`, the pages below this seq were released after an ack. -/
  released : Nat
  /-- The highest token acked: the pages below it are acknowledged. -/
  acked : Nat
  deriving DecidableEq, Repr

def Attempt.fresh : Attempt := ⟨true, 0, [], [], 0, 0⟩

namespace Attempt

variable (c : Config)

/--
Produce the next page. Never waits for the consumer: when memory is full, the oldest memory page
leaves it (to the spool under `none`; under write-behind it is already there).
-/
def produce (x : Attempt) : Attempt :=
  if x.alive ∧ x.produced < c.pages then
    let s := x.produced
    match c.level with
    | .volatile =>
      if s < x.acked then { x with produced := s + 1, released := s + 1 }
      else if x.mem.length < c.cap then { x with mem := x.mem ++ [s], produced := s + 1 }
      else
        match x.mem with
        | [] => { x with spool := x.spool ++ [s], produced := s + 1 }
        | o :: rest => { x with mem := rest ++ [s], spool := x.spool ++ [o], produced := s + 1 }
    | _ =>
      { x with
        mem :=
          if s < x.acked then x.mem
          else if x.mem.length < c.cap then x.mem ++ [s]
          else
            match x.mem with
            | [] => []
            | _ :: rest => rest ++ [s]
        spool := x.spool ++ [s]
        produced := s + 1 }
  else x

/-- Move every memory page to the spool (under write-behind they are already there). -/
def spill (x : Attempt) : Attempt :=
  if x.alive then
    match c.level with
    | .volatile => { x with mem := [], spool := x.spool ++ x.mem }
    | _ => { x with mem := [] }
  else x

/-- The worker running the attempt is lost. -/
def lose (x : Attempt) : Attempt :=
  { x with alive := false, mem := [], spool := if c.level = .durable then x.spool else [] }

/-- An ack of every page below `t`. A lost attempt's object-store spool is never released. -/
def ack (t : Nat) (x : Attempt) : Attempt :=
  if x.alive then
    match c.level with
    | .volatile =>
      { x with
        mem := x.mem.filter (t ≤ ·)
        spool := x.spool.filter (t ≤ ·)
        released := max x.released (min t x.produced)
        acked := max x.acked t }
    | _ => { x with mem := x.mem.filter (t ≤ ·), acked := max x.acked t }
  else x

end Attempt

/-- Whether a page is in some tier of the attempt: memory first, then the spool. -/
def Attempt.readable (x : Attempt) (s : Nat) : Bool := x.mem.contains s || x.spool.contains s

/-- The answer to a fetch from `t`: the contiguous readable pages from `t`, at most `batch`. -/
def Attempt.serve (c : Config) (x : Attempt) (t : Nat) : List Nat :=
  (List.range' t c.batch).takeWhile x.readable

/-- The consumer's rule: accept page `s` only when it is the next one, skip any other. -/
def accept (g : Nat → Nat) (st : Nat × List Nat) (s : Nat) : Nat × List Nat :=
  if s = st.1 then (st.1 + 1, st.2 ++ [g s]) else st

/-- Apply `f` to the `i`-th element. -/
def update {α : Type} : List α → Nat → (α → α) → List α
  | [], _, _ => []
  | x :: xs, 0, f => f x :: xs
  | x :: xs, i + 1, f => x :: update xs i f

structure Sys where
  attempts : List Attempt
  /-- The consumer's sequence token: the seq of the page it needs. -/
  next : Nat
  /-- The page contents the consumer received, in order. -/
  received : List Nat
  /-- The commit marker: the attempt whose output is the task's. -/
  marker : Option Nat
  /-- A fetch answered *gone*: the query is retried as a whole. -/
  failed : Bool
  deriving DecidableEq, Repr

def Sys.init : Sys := ⟨[], 0, [], none, false⟩

inductive Event where
  /-- Start a new attempt: the first one, a retry after a lost lease, or a speculative copy. -/
  | start
  | produce (a : Nat)
  /-- Attempt `a` moves every memory page to its spool. -/
  | spill (a : Nat)
  | lose (a : Nat)
  /-- The consumer fetches from attempt `a` with token `t`. -/
  | fetch (a t : Nat)
  /-- The consumer is lost, and its new attempt starts from token 0. -/
  | loseConsumer
  /--
  Attempt `a` commits with `putIfAbsent` on the task's marker. It won when the marker holds `a`
  afterwards, so a retried commit of the winner answers that it won again.
  -/
  | commit (a : Nat)
  deriving DecidableEq, Repr

inductive Response where
  | none
  | pages (seqs : List Nat)
  /-- The pages from the token were released (`none` only): the query retries. -/
  | gone
  /-- The attempt was lost: ask the coordinator for a live attempt or the committed output. -/
  | unknown
  | commit (won : Bool)
  deriving DecidableEq, Repr

/-- One event; `gen a s` is the content of page `s` of attempt `a`. -/
def Event.apply (c : Config) (gen : Nat → Nat → Nat) (e : Event) (s : Sys) : Response × Sys :=
  if s.failed then (.none, s)
  else
    match e with
    | .start => (.none, { s with attempts := s.attempts ++ [Attempt.fresh] })
    | .produce a => (.none, { s with attempts := update s.attempts a (Attempt.produce c) })
    | .spill a => (.none, { s with attempts := update s.attempts a (Attempt.spill c) })
    | .lose a => (.none, { s with attempts := update s.attempts a (Attempt.lose c) })
    | .fetch a t =>
      match s.attempts[a]? with
      | none => (.none, s)
      | some x =>
        if s.next < t then (.none, s)
        else if !x.alive && !(c.level == .durable && s.marker == some a) then (.unknown, s)
        else if t < x.released then (.gone, { s with failed := true })
        else
          let x' := x.ack c t
          let seqs := x'.serve c t
          let r := seqs.foldl (accept (gen a)) (s.next, s.received)
          (.pages seqs,
            { s with attempts := update s.attempts a (Attempt.ack c t), next := r.1, received := r.2 })
    | .loseConsumer => (.none, { s with next := 0, received := [] })
    | .commit a =>
      match s.attempts[a]? with
      | some x =>
        if x.alive ∧ x.produced = c.pages then
          match s.marker with
          | none => (.commit true, { s with marker := some a })
          | some b => (.commit (b == a), s)
        else (.commit false, s)
      | none => (.commit false, s)

def Event.step (c : Config) (gen : Nat → Nat → Nat) (e : Event) (s : Sys) : Sys :=
  (e.apply c gen s).2

/-- Run events from the initial state. -/
def run (c : Config) (gen : Nat → Nat → Nat) (events : List Event) : Sys :=
  events.foldl (fun s e => e.step c gen s) Sys.init

inductive Reachable (c : Config) (gen : Nat → Nat → Nat) : Sys → Prop where
  | init : Reachable c gen Sys.init
  | step {s : Sys} (e : Event) : Reachable c gen s → Reachable c gen (e.step c gen s)

/-- Deterministic output: every attempt produces the same page contents. -/
def Det (gen : Nat → Nat → Nat) : Prop := ∀ a b s, gen a s = gen b s

end Wvlet.Exchange
