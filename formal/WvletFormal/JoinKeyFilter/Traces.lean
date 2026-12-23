/-
Licensed under the Apache License, Version 2.0.

Conformance traces for the join-key filter model, exported as JSON so that a Scala test can replay
them against the engine's `PushDownFilters`. Each case is a join of two fixed inputs (keys with
NULLs and duplicates), a join kind, a conjunct over the preserved input's key (either input's key
for an inner join), and the rows of the filtered join (`sound_left`, `sound_right`,
`sound_inner_right`: the same as joining the two inputs each filtered by the conjunct).

`probe` lists, for each join kind and input, whether a runtime join filter may drop that input's
rows whose key is no key of the other input (`Probe.lean`), evaluated on the same inputs, for
replay against the engine's `Lowering.filteredProbe`.

`keyed` lists, for each list of build keys (NULLs dropped, duplicates kept), the ids of the rows of
`right` that reading a keyed table by the distinct keys returns (`Keyed.lean`), in ascending order,
for replay against the runner's `KeyedFragmentSource`.
-/
import WvletFormal.JoinKeyFilter.Findings
import WvletFormal.JoinKeyFilter.Probe
import WvletFormal.JoinKeyFilter.Keyed

namespace Wvlet.JoinKeyFilter.Traces

open Wvlet.JoinKeyFilter

private def jstr (s : String) : String := "\"" ++ s ++ "\""

private def jobj (fields : List (String × String)) : String :=
  "{" ++ ", ".intercalate (fields.map fun (k, v) => jstr k ++ ": " ++ v) ++ "}"

private def jarr (items : List String) : String := "[" ++ ", ".intercalate items ++ "]"

/-- The conjuncts of the traces, each with its SQL text over the key column `{k}`. -/
inductive PredE where
  | eq (n : Int)
  | ne (n : Int)
  | gt (n : Int)
  | inList (ns : List Int)
  | isNull
  | coalesceEq (d n : Int)

def PredE.eval : PredE → Pred
  | .eq n, v => match v with | none => .unk | some a => if a = n then .tt else .ff
  | .ne n, v => match v with | none => .unk | some a => if a = n then .ff else .tt
  | .gt n, v => match v with | none => .unk | some a => if a > n then .tt else .ff
  | .inList ns, v => match v with | none => .unk | some a => if ns.contains a then .tt else .ff
  | .isNull, v => if v.isNone then .tt else .ff
  | .coalesceEq d n, v => if v.getD d = n then .tt else .ff

def PredE.sql (k : String) : PredE → String
  | .eq n => s!"{k} = {n}"
  | .ne n => s!"{k} <> {n}"
  | .gt n => s!"{k} > {n}"
  | .inList ns => s!"{k} in ({", ".intercalate (ns.map toString)})"
  | .isNull => s!"{k} is null"
  | .coalesceEq d n => s!"coalesce({k}, {d}) = {n}"

def preds : List PredE :=
  [.eq 2, .ne 2, .gt 1, .inList [1, 4], .isNull, .coalesceEq 1 1]

def ls : List Row := [⟨none, 0⟩, ⟨some 1, 1⟩, ⟨some 2, 2⟩, ⟨some 2, 3⟩, ⟨some 3, 4⟩]
def rs : List Row := [⟨none, 10⟩, ⟨some 1, 11⟩, ⟨some 2, 12⟩, ⟨some 2, 13⟩, ⟨some 4, 14⟩]

def kindName : Kind → String
  | .inner => "inner"
  | .left => "left"
  | .right => "right"
  | .semi => "semi"
  | .anti => "anti"

/-- The join kinds, each with the inputs whose key a conjunct reads. -/
def kinds : List (Kind × String) :=
  [(.inner, "left"), (.inner, "right"), (.left, "left"), (.right, "right"), (.semi, "left"),
    (.anti, "left")]

def jopt : Option Nat → String
  | none => "null"
  | some n => toString n

def jrowsIn (rows : List Row) : String :=
  jarr (rows.map fun r => jarr [(match r.key with | none => "null" | some k => toString k),
    toString r.id])

def caseJson (k : Kind) (side : String) (p : PredE) : String :=
  let out := join (fun _ _ => true) k (keep p.eval ls) (keep p.eval rs)
  jobj [("kind", jstr (kindName k)), ("side", jstr side), ("pred", jstr (p.sql "{k}")),
    ("rows", jarr (out.map fun o => jarr [jopt (o.1.map Row.id), jopt (o.2.map Row.id)]))]

/-- The exact runtime filter of a build: TRUE on its non-NULL keys. -/
def keysOf (rows : List Row) : Pred := fun v =>
  match v with
  | none => .ff
  | some a => if rows.any (fun r => r.key == some a) then .tt else .ff

/-- Whether filtering the `side` input by the other input's keys keeps the join's rows. -/
def probeSound (k : Kind) (side : String) : Bool :=
  let θ : Residual := fun _ _ => true
  let filtered :=
    if side == "left" then join θ k (keep (keysOf rs) ls) rs
    else join θ k ls (keep (keysOf ls) rs)
  decide (filtered = join θ k ls rs)

def allKinds : List Kind := [.inner, .left, .right, .semi, .anti]

def probeJson (k : Kind) (side : String) : String :=
  jobj [("kind", jstr (kindName k)), ("side", jstr side),
    ("sound", if probeSound k side then "true" else "false")]

def keyLists : List (List Int) := [[], [1], [2], [2, 1], [1, 2, 4], [3], [2, 2, 3]]

def keyedJson (ks : List Int) : String :=
  jobj [("keys", jarr (ks.map toString)),
    ("ids", jarr (((readKeys rs ks.eraseDups).map Row.id).mergeSort.map toString))]

/-- The fixture document. -/
def fixture : String :=
  let cases := kinds.flatMap fun (k, side) => preds.map fun p => caseJson k side p
  let probes := allKinds.flatMap fun k => ["left", "right"].map fun side => probeJson k side
  "{\n" ++
  "  \"generatedBy\": \"formal: lake exe join-key-filter-traces (do not edit by hand)\",\n" ++
  "  \"left\": " ++ jrowsIn ls ++ ",\n" ++
  "  \"right\": " ++ jrowsIn rs ++ ",\n" ++
  "  \"cases\": [\n" ++ ",\n".intercalate (cases.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"probe\": [\n" ++ ",\n".intercalate (probes.map ("    " ++ ·)) ++ "\n  ],\n" ++
  "  \"keyed\": [\n" ++ ",\n".intercalate (keyLists.map (("    " ++ ·) ∘ keyedJson)) ++ "\n  ]\n" ++
  "}\n"

end Wvlet.JoinKeyFilter.Traces
