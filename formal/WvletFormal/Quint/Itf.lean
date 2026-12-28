/-
Licensed under the Apache License, Version 2.0.

Reads the traces of Quint's simulator (`quint run --mbt --out-itf`), in the Informal Trace Format:
integers are `{"#bigint": "1"}`, sets `{"#set": [..]}`, and maps `{"#map": [[key, value], ..]}`.
-/
import Lean.Data.Json

namespace Wvlet.Quint

open Lean (Json)

abbrev Result := Except String

/-- One state of a trace: the spec's variables, and the action that led to it. -/
structure State where
  json : Json
  /-- What Quint puts before a variable's name, such as `Faults::ClusterLifecycle::`. -/
  pre : String

def State.var (s : State) (name : String) : Result Json := s.json.getObjVal? (s.pre ++ name)

def State.action (s : State) : Result String := do (← s.json.getObjVal? "mbt::actionTaken").getStr?

/-- The value that the action picked for `name`. -/
def State.pick (s : State) (name : String) : Result Json := do
  let p ← (← s.json.getObjVal? "mbt::nondetPicks").getObjVal? name
  if (← (← p.getObjVal? "tag").getStr?) = "Some" then p.getObjVal? "value"
  else throw s!"The action picked no {name}"

def field (j : Json) (name : String) : Result Json := j.getObjVal? name

def str (j : Json) : Result String := j.getStr?

def nat (j : Json) : Result Nat := do
  let s ← (← j.getObjVal? "#bigint").getStr?
  match s.toNat? with
  | some n => pure n
  | none => throw s!"Not a natural number: {s}"

def set (j : Json) : Result (List Json) := do pure (← (← j.getObjVal? "#set").getArr?).toList

/-- The value of `key` in a map. -/
def valueAt (j : Json) (key : Json) : Result Json := do
  for e in ← (← j.getObjVal? "#map").getArr? do
    if (← e.getArrVal? 0) == key then return ← e.getArrVal? 1
  throw s!"No key {key.compress}"

def int (n : Nat) : Json := Json.mkObj [("#bigint", Json.str (toString n))]

/-- The states of a trace whose spec has a variable `var`. -/
def states (text var : String) : Result (List State) := do
  let j ← Json.parse text
  let names ← (← (← j.getObjVal? "vars").getArr?).toList.mapM (·.getStr?)
  match names.find? (·.endsWith ("::" ++ var)) with
  | none => throw s!"The trace has no variable {var}"
  | some n =>
    let pre := (n.dropEnd var.length).toString
    pure ((← (← j.getObjVal? "states").getArr?).toList.map (⟨·, pre⟩))

end Wvlet.Quint
