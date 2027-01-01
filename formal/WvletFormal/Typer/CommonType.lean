/-
Licensed under the Apache License, Version 2.0.

Model of the common type of numbers with decimals in `TypeInference.findCommonType`
(wvlet-lang/src/main/scala/wvlet/lang/compiler/typer/TypeInference.scala), for the branches of an
`if` or a `case`. Without a decimal the rule is `findCommonType` of Coercion.lean.

A branch may be any of the values, so the decimal must hold every branch: unlike arithmetic, which
leaves the digits to the engine, an integer adds its own digits.
-/
import WvletFormal.Typer.Operators

namespace Wvlet.Typer.CommonType

open Wvlet.Typer
open Wvlet.Typer.Ty
open Wvlet.Typer.Operators
open Wvlet.Typer.Operators.Operand

/-- The integer digits that hold a value of the type, for the types that a decimal can hold. -/
def integerDigits : Operand → Nat
  | ty byte => 3
  | ty short => 5
  | ty int | ty long => 19
  | decimal p s => p - s
  | _ => 0

def scale : Operand → Nat
  | decimal _ s => s
  | _ => 0

def isDecimal : Operand → Bool
  | decimal _ _ => true
  | _ => false

/-- The largest value of `f` over the list. -/
def maxOf (f : Operand → Nat) (ts : List Operand) : Nat := ts.foldr (fun t m => max (f t) m) 0

/-- The common type of numbers and NULLs with a decimal among them, `none` for other lists. -/
def withDecimals (ts : List Operand) : Option Operand :=
  if ts.any isDecimal && ts.all isNumberOrNull then
    some <|
      if ty double ∈ ts then ty double
      else if ty float ∈ ts then ty float
      else if ty real ∈ ts then ty real
      else decimal (min maxPrecision (maxOf integerDigits ts + maxOf scale ts)) (maxOf scale ts)
  else none

theorem le_maxOf (f : Operand → Nat) (ts : List Operand) (t : Operand) (h : t ∈ ts) :
    f t ≤ maxOf f ts := by
  induction ts with
  | nil => simp at h
  | cons x xs ih =>
    simp only [maxOf, List.foldr_cons]
    rcases List.mem_cons.mp h with rfl | h
    · exact Nat.le_max_left _ _
    · exact Nat.le_trans (ih h) (Nat.le_max_right _ _)

theorem maxOf_le (f : Operand → Nat) (ts : List Operand) (n : Nat) (h : ∀ t ∈ ts, f t ≤ n) :
    maxOf f ts ≤ n := by
  induction ts with
  | nil => simp [maxOf]
  | cons x xs ih =>
    simp only [maxOf, List.foldr_cons]
    exact Nat.max_le.mpr ⟨h x (by simp), ih fun t ht => h t (by simp [ht])⟩

theorem maxOf_congr (f : Operand → Nat) (ts us : List Operand) (h : ∀ t, t ∈ ts ↔ t ∈ us) :
    maxOf f ts = maxOf f us :=
  Nat.le_antisymm (maxOf_le f ts _ fun t ht => le_maxOf f us t ((h t).mp ht))
    (maxOf_le f us _ fun t ht => le_maxOf f ts t ((h t).mpr ht))

/-- The order of the branches and repeated types don't matter. -/
theorem withDecimals_congr (ts us : List Operand) (h : ∀ t, t ∈ ts ↔ t ∈ us) :
    withDecimals ts = withDecimals us := by
  have hany : ts.any isDecimal = us.any isDecimal := by
    rw [Bool.eq_iff_iff]; simp only [List.any_eq_true, h]
  have hall : ts.all isNumberOrNull = us.all isNumberOrNull := by
    rw [Bool.eq_iff_iff]; simp only [List.all_eq_true, h]
  simp only [withDecimals, hany, hall, h, maxOf_congr _ ts us h]

/-- A decimal result keeps the digits after the point of every branch, and, below the 38-digit cap,
those before it. -/
theorem withDecimals_holds (ts : List Operand) (p s : Nat)
    (h : withDecimals ts = some (decimal p s)) (t : Operand) (ht : t ∈ ts) :
    scale t ≤ s ∧ (maxOf integerDigits ts + s ≤ maxPrecision → integerDigits t ≤ p - s) := by
  have hs := le_maxOf scale ts t ht
  have hi := le_maxOf integerDigits ts t ht
  simp only [withDecimals] at h
  repeat' split at h
  all_goals simp at h
  obtain ⟨rfl, rfl⟩ := h
  refine ⟨hs, fun hc => ?_⟩
  rw [Nat.min_eq_right hc]
  omega

/-- It is the smallest such decimal. -/
theorem withDecimals_least (ts : List Operand) (p s i j : Nat)
    (h : withDecimals ts = some (decimal p s))
    (hb : ∀ t ∈ ts, integerDigits t ≤ i ∧ scale t ≤ j) : s ≤ j ∧ p - s ≤ i := by
  have hs := maxOf_le scale ts j fun t ht => (hb t ht).2
  have hi := maxOf_le integerDigits ts i fun t ht => (hb t ht).1
  simp only [withDecimals] at h
  repeat' split at h
  all_goals simp at h
  obtain ⟨rfl, rfl⟩ := h
  exact ⟨hs, by omega⟩

/-- Decimals of one type keep it. -/
theorem withDecimals_same (p s : Nat) (h : s ≤ p) (hp : p ≤ maxPrecision) :
    withDecimals [decimal p s, decimal p s] = some (decimal p s) := by
  simp only [maxPrecision] at hp
  simp [withDecimals, maxOf, integerDigits, scale, isDecimal, isNumberOrNull, isNumber, maxPrecision]
  omega

/-- NULL adds nothing. -/
theorem withDecimals_null (ts : List Operand) :
    withDecimals (ty null :: ts) = withDecimals ts := by
  simp [withDecimals, isDecimal, isNumberOrNull, maxOf, integerDigits, scale]

end Wvlet.Typer.CommonType
