/-
Licensed under the Apache License, Version 2.0.

PIVOT to GROUP BY (`TrinoRewritePivot` in wvlet-lang): Trino has no pivot, so

  `from t pivot on s in ('a', 'b') group by id agg k.sum`

becomes one filtered aggregate per combination of the listed values and aggregate:

  `select id, sum(k) filter (where s = 'a') as a, sum(k) filter (where s = 'b') as b
   from t group by id`

What a pivot means (`pivot`) is defined without the rewrite, by the table it turns: the long form
(`longForm`) aggregates the input by the grouping keys *and* the pivot keys, one row per
combination in the data. The pivot has one row per group of the grouping keys, and spreads the long
form over its columns: the cell of a group and a listed combination is the value in the long form's
row of the two, or, when the data has no such row, the aggregate over no rows (0 for a count, NULL
for a sum). Values match as in GROUP BY, where NULL is equal to NULL, so a NULL in the list names
the rows whose pivot key is NULL.

The rewrite (`rewrite`) never builds the long form. `rewrite_eq` proves that both give the same
rows, for any number of pivot keys, listed values, and aggregates, for given and implied grouping
keys, and for an aggregate of any kind: a function of the list of rows it reads, so also one that
keeps NULLs or depends on the order of its rows. The rows even come in the same order here, which
SQL doesn't promise.
-/
import WvletFormal.Fusion.Rule

namespace Wvlet.Pivot

open Wvlet.Rewrite (Value Tri)
open Wvlet.Algebra

/-! ### Aggregates -/

/-- How the fixture writes a call. No definition of the model reads it. -/
inductive Label where
  /-- The call up to its FILTER clause, and whether it has a clause before the rewrite. -/
  | fn (sql : String) (hasOwn : Bool)
  | countIf (w : Cond)

/-- An aggregate call: any function of the rows it reads, the columns in its text, and the
condition of its own FILTER clause. -/
structure Call where
  label : Label
  f : Rel → Value
  reads : List Col
  own : Option Cond

/-- The value over the rows of a group. -/
def Call.eval (c : Call) (rs : Rel) : Value :=
  match c.own with
  | none => c.f rs
  | some p => c.f (filter p rs)

/-- An item of `agg`: an expression over aggregate calls, such as `k.sum / _.count`. -/
inductive Item where
  | call (c : Call)
  | lit (v : Value)
  | bin (op : Value → Value → Value) (a b : Item)

def Item.eval (rs : Rel) : Item → Value
  | .call c => c.eval rs
  | .lit v => v
  | .bin op a b => op (a.eval rs) (b.eval rs)

/-- The columns an item reads, those of a FILTER clause included. -/
def Item.reads : Item → List Col
  | .call c => c.reads ++ (c.own.map Cond.reads).getD []
  | .lit _ => []
  | .bin _ a b => a.reads ++ b.reads

/-- `count(*)`. -/
def countRows : Item := .call ⟨.fn "count(*)" false, fun rs => .int rs.length, [], none⟩

/-! ### What a pivot means -/

/-- `on c in (v1, ..., vn)`. -/
structure Key where
  col : Col
  values : List Value

/-- `pivot on ... group by ... agg ...` over an input with the columns `cols`. A grouping key is
any expression over a row. -/
structure Pivot where
  cols : List Col
  on : List Key
  groupBy : List (Row → Value)
  aggs : List Item

/-- The items to compute: a pivot without an `agg` counts rows. -/
def Pivot.items (p : Pivot) : List Item :=
  match p.aggs with
  | [] => [countRows]
  | as => as

/-- The grouping keys: those given, or else every column that is no pivot key and that no aggregate
reads. -/
def Pivot.keys (p : Pivot) : List (Row → Value) :=
  match p.groupBy with
  | [] => (p.cols.filter fun c =>
      p.on.all (fun k => k.col != c) && p.aggs.all (fun a => !a.reads.contains c)).map
        fun c r => r c
  | ks => ks

def keyOf (keys : List (Row → Value)) (r : Row) : List Value := keys.map (· r)

/-- The row's values of the pivot keys. -/
def onOf (on : List Key) (r : Row) : List Value := on.map fun k => r k.col

/-- Every combination of the listed values, those of the last key changing fastest. A value listed
twice gives its columns twice. -/
def combos : List Key → List (List Value)
  | [] => [[]]
  | k :: ks => k.values.flatMap fun v => (combos ks).map (v :: ·)

/-- A row of the long form: the grouping keys, the pivot keys, and the aggregates. -/
structure LongRow where
  key : List Value
  on : List Value
  vals : List Value

/-- `group by <grouping keys>, <pivot keys> agg ...`. -/
def longForm (p : Pivot) (rs : Rel) : List LongRow :=
  ((rs.map fun r => (keyOf p.keys r, onOf p.on r)).eraseDups).map fun ko =>
    ⟨ko.1, ko.2, p.items.map
      (Item.eval (rs.filter fun r => decide (keyOf p.keys r = ko.1 ∧ onOf p.on r = ko.2)))⟩

/-- The groups of the result: the distinct keys of the input, or the one group of an aggregation
without keys, which also an empty input has. -/
def groupKeys (keys : List (Row → Value)) (rs : Rel) : List (List Value) :=
  if keys.isEmpty then [[]] else (rs.map (keyOf keys)).eraseDups

/-- The cells of a group for one combination: the long form's row of the two, or the aggregates
over no rows. -/
def cells (p : Pivot) (rs : Rel) (k o : List Value) : List Value :=
  match (longForm p rs).find? (fun l => decide (l.key = k ∧ l.on = o)) with
  | some l => l.vals
  | none => p.items.map (Item.eval [])

/-- The rows of a pivot. -/
def pivot (p : Pivot) (rs : Rel) : List (List Value) :=
  (groupKeys p.keys rs).map fun k => k ++ (combos p.on).flatMap (cells p rs k)

/-! ### The rewrite, as `TrinoRewritePivot.rewritePivot` does it -/

/-- `groupingKeys`: `used` holds the columns of the pivot keys and the aggregates. -/
def rewriteKeys (p : Pivot) : List (Row → Value) :=
  match p.groupBy with
  | [] =>
    let used := p.on.map (·.col) ++ p.aggs.flatMap Item.reads
    (p.cols.filter fun c => !used.contains c).map fun c r => r c
  | ks => ks

/-- `combinations`. -/
def combinations : List Key → List (List (Col × Value))
  | [] => [[]]
  | k :: ks => k.values.flatMap fun v => (combinations ks).map ((k.col, v) :: ·)

/-- `Eq(k, v)`: Wvlet's `k = null` is a null check, printed as `k is null`. -/
def eqLit (c : Col) (v : Value) : Cond :=
  if v = .null then .isNull (.col c) else .eq (.col c) (.lit v)

/-- `cond`: the `and` of the combination's comparisons, from the left. The rule never sees a pivot
without keys, whose condition is TRUE here. -/
def condOf : List (Col × Value) → Cond
  | [] => Fusion.always
  | cv :: cvs => cvs.foldl (fun a x => .and a (eqLit x.1 x.2)) (eqLit cv.1 cv.2)

/-- `filtered`: each aggregate call reads only the rows of `w`, through a FILTER clause, and a
clause `c` of its own becomes `(c) and w`. -/
def Item.filtered (w : Cond) : Item → Item
  | .call c => .call { c with own := some (match c.own with | none => w | some o => .and o w) }
  | .lit v => .lit v
  | .bin op a b => .bin op (a.filtered w) (b.filtered w)

/-- `count_if(w)`, the column of a pivot without aggregates. -/
def countIf (w : Cond) : Item := 
  .call ⟨.countIf w, fun rs => .int (rs.countP w.holds), w.reads, none⟩

/-- `pivotItems`. -/
def pivotItems (p : Pivot) : List Item :=
  (combinations p.on).flatMap fun c =>
    match p.aggs with
    | [] => [countIf (condOf c)]
    | as => as.map (Item.filtered (condOf c))

/-- SQL's GROUP BY: each key with the rows of its group. Without keys, all rows are one group, also
when there are none. -/
def sqlGroupBy (keys : List (Row → Value)) (rs : Rel) : List (List Value × Rel) :=
  if keys.isEmpty then [([], rs)]
  else ((rs.map (keyOf keys)).eraseDups).map fun k =>
    (k, rs.filter fun r => decide (keyOf keys r = k))

/-- `select <keys>, <pivotItems> from <input> group by <keys>`. -/
def rewrite (p : Pivot) (rs : Rel) : List (List Value) :=
  (sqlGroupBy (rewriteKeys p) rs).map fun g => g.1 ++ (pivotItems p).map (Item.eval g.2)

/-! ### Soundness -/

theorem rewriteKeys_eq (p : Pivot) : rewriteKeys p = p.keys := by
  unfold rewriteKeys Pivot.keys
  split
  · simp only
    congr 1
    apply List.filter_congr
    intro c _
    apply Bool.eq_iff_iff.mpr
    simp
  · rfl

theorem holds_eqLit (c : Col) (v : Value) (r : Row) :
    (eqLit c v).holds r = decide (r c = v) := by
  unfold eqLit
  split
  · next h => subst h; by_cases hr : r c = .null <;> simp [Cond.holds, Cond.eval, Term.eval, hr]
  · next h =>
    apply Bool.eq_iff_iff.mpr
    simp only [Cond.holds, Cond.eval, Term.eval, beq_iff_eq, eqTri_eq_true, decide_eq_true_eq]
    constructor
    · exact (·.2)
    · intro hr; exact ⟨hr ▸ h, hr⟩

private theorem holds_foldl (cvs : List (Col × Value)) (a : Cond) (r : Row) :
    (cvs.foldl (fun a x => Cond.and a (eqLit x.1 x.2)) a).holds r =
      (a.holds r && cvs.all fun x => decide (r x.1 = x.2)) := by
  induction cvs generalizing a with
  | nil => simp
  | cons x xs ih => simp [ih, Cond.holds_and, holds_eqLit, Bool.and_assoc]

/-- The condition holds on exactly the rows whose pivot keys have the combination's values. -/
theorem holds_condOf (cvs : List (Col × Value)) (r : Row) :
    (condOf cvs).holds r = decide ((cvs.map fun x => r x.1) = cvs.map (·.2)) := by
  have h : ∀ l : List (Col × Value),
      (l.all fun x => decide (r x.1 = x.2)) = decide ((l.map fun x => r x.1) = l.map (·.2)) := by
    intro l
    induction l with
    | nil => rfl
    | cons x xs ih => simp only [List.all_cons, ih, List.map_cons, List.cons.injEq,
        Bool.decide_and]
  cases cvs with
  | nil => simp [condOf, Fusion.always, Cond.holds, Cond.eval, Term.eval]
  | cons x xs =>
    rw [condOf, holds_foldl, holds_eqLit, ← h (x :: xs), List.all_cons]

/-- The combinations name the pivot keys in order. -/
theorem combinations_cols (on : List Key) :
    ∀ c ∈ combinations on, c.map (·.1) = on.map (·.col) := by
  induction on with
  | nil => simp [combinations]
  | cons k ks ih =>
    simp only [combinations, List.mem_flatMap, List.mem_map]
    rintro _ ⟨v, _, c, hc, rfl⟩
    simp [ih c hc]

/-- The combinations hold the values of the pivot's columns, in their order. -/
theorem combinations_values (on : List Key) :
    (combinations on).map (·.map (·.2)) = combos on := by
  induction on with
  | nil => rfl
  | cons k ks ih =>
    simp only [combinations, combos, List.map_flatMap, ← ih, List.map_map]
    rfl

theorem holds_combination (on : List Key) (c : List (Col × Value)) (hc : c ∈ combinations on)
    (r : Row) : (condOf c).holds r = decide (onOf on r = c.map (·.2)) := by
  have h : (c.map fun x => r x.1) = onOf on r := by
    have := congrArg (List.map r) (combinations_cols on c hc)
    simpa [onOf, List.map_map, Function.comp_def] using this
  rw [holds_condOf, h]

/-- A filtered item over the rows of a group is the item over the group's rows of `w`. -/
theorem eval_filtered (w : Cond) (rs : Rel) (i : Item) :
    (i.filtered w).eval rs = i.eval (filter w rs) := by
  induction i with
  | call c =>
    cases h : c.own with
    | none => simp [Item.filtered, Item.eval, Call.eval, h]
    | some o =>
      simp only [Item.filtered, Item.eval, Call.eval, h, filter, List.filter_filter]
      congr 1
      apply List.filter_congr
      intro r _
      rw [Cond.holds_and]
  | lit v => rfl
  | bin op a b iha ihb => simp only [Item.filtered, Item.eval, iha, ihb]

theorem eval_countIf (w : Cond) (rs : Rel) :
    (countIf w).eval rs = countRows.eval (filter w rs) := by
  simp [countIf, countRows, Item.eval, Call.eval, filter, List.countP_eq_length_filter]

/-- The items of one combination are the pivot's items over the group's rows of the combination. -/
theorem items_eq (p : Pivot) (w : Cond) (g : Rel) :
    (match p.aggs with
      | [] => [countIf w]
      | as => as.map (Item.filtered w)).map (Item.eval g) =
      p.items.map (Item.eval (filter w g)) := by
  unfold Pivot.items
  cases p.aggs with
  | nil => simp [eval_countIf]
  | cons a as => simp [eval_filtered]

/-- The cells of a group and a combination are the aggregates over the input's rows of the two:
reading the long form, or no rows when it has no such row, is the same. -/
theorem cells_eq (p : Pivot) (rs : Rel) (k o : List Value) :
    cells p rs k o = p.items.map
      (Item.eval (rs.filter fun r => decide (keyOf p.keys r = k ∧ onOf p.on r = o))) := by
  unfold cells
  split
  · next l h =>
    have hp := List.find?_some h
    have hm := List.mem_of_find?_eq_some h
    simp only [decide_eq_true_eq] at hp
    simp only [longForm, List.mem_map] at hm
    obtain ⟨ko, _, rfl⟩ := hm
    simp only at hp
    rw [hp.1, hp.2]
  · next h =>
    have hnil : (rs.filter fun r => decide (keyOf p.keys r = k ∧ onOf p.on r = o)) = [] := by
      apply List.filter_eq_nil_iff.mpr
      intro r hr hk
      simp only [decide_eq_true_eq] at hk
      have := List.find?_eq_none.mp h
      apply this ⟨k, o, p.items.map
        (Item.eval (rs.filter fun r => decide (keyOf p.keys r = k ∧ onOf p.on r = o)))⟩
      · simp only [longForm, List.mem_map, List.mem_eraseDups]
        exact ⟨(k, o), ⟨r, hr, by rw [hk.1, hk.2]⟩, rfl⟩
      · simp
    rw [hnil]

private theorem flatMap_congr {α β : Type} {l : List α} {f g : α → List β}
    (h : ∀ a ∈ l, f a = g a) : l.flatMap f = l.flatMap g := by
  rw [List.flatMap_def, List.flatMap_def, List.map_congr_left h]

/-- The row of a group: its key, then the items over the group's rows of each combination. -/
private theorem row_eq (p : Pivot) (rs : Rel) (k : List Value) :
    (pivotItems p).map (Item.eval (rs.filter fun r => decide (keyOf p.keys r = k))) =
      (combos p.on).flatMap (cells p rs k) := by
  unfold pivotItems
  rw [← combinations_values, List.flatMap_map, List.map_flatMap]
  apply flatMap_congr
  intro c hc
  rw [items_eq, cells_eq]
  congr 2
  simp only [filter, List.filter_filter]
  apply List.filter_congr
  intro r _
  rw [holds_combination p.on c hc]
  simp [Bool.and_comm]

/-- **The rewrite keeps the rows of the pivot**, for every pivot and input. -/
theorem rewrite_eq (p : Pivot) (rs : Rel) : rewrite p rs = pivot p rs := by
  unfold rewrite pivot sqlGroupBy groupKeys
  rw [rewriteKeys_eq]
  split
  · next h =>
    have hk : p.keys = [] := List.isEmpty_iff.mp h
    have hall : (rs.filter fun r => decide (keyOf p.keys r = [])) = rs := by
      apply List.filter_eq_self.mpr
      intro r _
      simp [hk, keyOf]
    have := row_eq p rs []
    rw [hall] at this
    simp [this]
  · simp only [List.map_map]
    apply List.map_congr_left
    intro k _
    simp [Function.comp, row_eq]

/-! ### The edge cases -/

/-- Every group of the input has a row, also one with no row for any listed value. -/
theorem group_kept (p : Pivot) (rs : Rel) (r : Row) (hr : r ∈ rs) :
    ∃ row ∈ pivot p rs, row.take p.keys.length = keyOf p.keys r := by
  refine ⟨keyOf p.keys r ++ (combos p.on).flatMap (cells p rs (keyOf p.keys r)), ?_, ?_⟩
  · unfold pivot groupKeys
    apply List.mem_map.mpr
    refine ⟨_, ?_, rfl⟩
    split
    · next h => simp [List.isEmpty_iff.mp h, keyOf]
    · exact List.mem_eraseDups.mpr (List.mem_map.mpr ⟨r, hr, rfl⟩)
  · have : p.keys.length = (keyOf p.keys r).length := by simp [keyOf]
    rw [this, List.take_left]

/-- A combination that a group has no rows of gives the aggregates over no rows. -/
theorem cells_empty (p : Pivot) (rs : Rel) (k o : List Value)
    (h : ∀ r ∈ rs, ¬(keyOf p.keys r = k ∧ onOf p.on r = o)) :
    cells p rs k o = p.items.map (Item.eval []) := by
  rw [cells_eq, List.filter_eq_nil_iff.mpr (by simpa using h)]

/-- An empty input has no groups. -/
theorem empty_input (p : Pivot) (h : p.keys ≠ []) : pivot p [] = [] := by
  simp [pivot, groupKeys, h]

/-- Without a grouping key, as when the pivot reads every column, an empty input gives one row of
aggregates over no rows. -/
theorem empty_input_no_keys (p : Pivot) (h : p.keys = []) :
    pivot p [] = [(combos p.on).flatMap fun _ => p.items.map (Item.eval [])] := by
  have hc : cells p [] [] = fun _ => p.items.map (Item.eval []) :=
    funext fun o => cells_empty p [] [] o (by simp)
  simp [pivot, groupKeys, h, hc]

/-- A row whose pivot key is NULL counts only where the list says NULL. -/
theorem null_only_where_listed (c : List (Col × Value)) (r : Row) (x : Col × Value) (hx : x ∈ c)
    (hr : r x.1 = .null) (h : (condOf c).holds r = true) : x.2 = .null := by
  rw [holds_condOf, decide_eq_true_eq] at h
  have := List.map_inj_left.mp h x hx
  rw [← this, hr]

end Wvlet.Pivot
