/-
Licensed under the Apache License, Version 2.0.

Filters below windows (the engine's `PushDownFilters` with `window_partition_filters`, and
`WindowSemiJoins`). A window call gives each row a value computed from the rows of its partition,
in their order: `f (the partition) row`, for any f, so rankings, frames and aggregates are all
covered. A filter that takes one value per partition key removes whole partitions, and commutes with
the window (`push`): comparisons of partition keys, conditions on columns the key determines, and
semi and anti joins on the key. A filter p that only implies such a filter q may add q below the
window and stay above it (`pushImplied`): `d >= '2020-02-15'` implies `d >= '2020-01-01'`, which is
one value per `year(d)`. Conditions are Booleans here: a WHERE keeps the rows where the condition is
TRUE, so NULL and FALSE are both `false`.

Several calls are one f per call: `push` and `pushImplied` need q to be one value per partition of
every call. Without that, `split_changes` shows the window's values change.

Not modeled: which conditions the engine finds to be determined, and the bounds it derives.
-/
namespace Wvlet.WindowFilter

variable {α κ β : Type} [DecidableEq κ]

/-- The rows of `rs` in the partition of key k. -/
def part (key : α → κ) (k : κ) (rs : List α) : List α := rs.filter fun a => decide (key a = k)

/-- Each row with the value of a window call partitioned by `key`. -/
def window (key : α → κ) (f : List α → α → β) (rs : List α) : List (α × β) :=
  rs.map fun a => (a, f (part key (key a) rs) a)

/-- q has one value per partition key. -/
def Determined (key : α → κ) (q : α → Bool) : Prop := ∀ a b, key a = key b → q a = q b

/-- A filter of whole partitions keeps every row of a partition it keeps a row of. -/
theorem part_filter (key : α → κ) (q : α → Bool) (hq : Determined key q) (rs : List α) (a : α)
    (ha : q a = true) : part key (key a) (rs.filter q) = part key (key a) rs := by
  unfold part
  rw [List.filter_filter]
  apply List.filter_congr
  intro b _
  by_cases h : key b = key a
  · simp [h, hq b a h, ha]
  · simp [h]

/-- A filter that the partition key determines commutes with the window. -/
theorem push (key : α → κ) (f : List α → α → β) (q : α → Bool) (hq : Determined key q)
    (rs : List α) :
    (window key f rs).filter (fun r => q r.1) = window key f (rs.filter q) := by
  unfold window
  rw [List.filter_map]
  apply List.map_congr_left
  intro a ha
  have h : q a = true := (List.mem_filter.mp ha).2
  rw [part_filter key q hq rs a h]

/-- A filter p that implies a filter q the partition key determines: q below, p above. -/
theorem pushImplied (key : α → κ) (f : List α → α → β) (p q : α → Bool) (hq : Determined key q)
    (hpq : ∀ a, p a = true → q a = true) (rs : List α) :
    (window key f rs).filter (fun r => p r.1) =
      (window key f (rs.filter q)).filter (fun r => p r.1) := by
  rw [← push key f q hq rs, List.filter_filter]
  apply List.filter_congr
  intro r _
  have h := hpq r.1
  cases hp : p r.1 <;> simp_all

/-- Necessity: a filter that splits a partition changes the window's values. -/
theorem split_changes :
    (window (fun _ : Nat => ()) (fun rs _ => rs.length) [1, 2]).filter (fun r => r.1 == 1) ≠
      window (fun _ : Nat => ()) (fun rs _ => rs.length) ([1, 2].filter (· == 1)) := by
  decide

end Wvlet.WindowFilter
