/-
Licensed under the Apache License, Version 2.0.

Replay traces of a Quint spec on the Lean model that has the same steps:
`lake exe quint-traces <spec> <trace.itf.json>..`. Run by `formal/quint/traces.sh`.
-/
import WvletFormal.Quint.Cluster
import WvletFormal.Quint.FlowRuns
import WvletFormal.Quint.JobPools
import WvletFormal.Quint.Oltp

open Wvlet.Quint

/-- A spec's check of one trace, which returns what it covered, and what all must cover. -/
def specs : List (String × (String → Result (List String)) × List String) :=
  [("ClusterLifecycle", Cluster.check, Cluster.required),
    ("FlowRuns", FlowRuns.check, FlowRuns.required),
    ("JobPools", JobPools.check, JobPools.required),
    ("OltpFailover", Oltp.check, Oltp.required)]

def main (args : List String) : IO UInt32 := do
  match args with
  | name :: files@(_ :: _) =>
    match specs.lookup name with
    | none => IO.eprintln s!"Unknown spec {name}"; return 2
    | some (check, required) =>
      let mut seen : List String := []
      for f in files do
        match check (← IO.FS.readFile f) with
        | .ok s => seen := s ++ seen
        | .error e => IO.println s!"DISAGREE {f}: {e}"; return 1
      let count (r : String) := (seen.filter (· == r)).length
      let counts := required.map fun r => s!"{r} {count r}"
      IO.println s!"{name}: {files.length} traces agree ({", ".intercalate counts})"
      let missing := required.filter (count · = 0)
      if missing.isEmpty then return 0
      IO.println s!"NOT COVERED: {", ".intercalate missing}"
      return 3
  | _ => IO.eprintln "Usage: quint-traces <spec> <trace.itf.json>.."; return 2
