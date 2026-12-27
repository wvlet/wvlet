/-
Licensed under the Apache License, Version 2.0.

The filter movement of a federated statement (`FederationPushdown` in the runner, toggle
`federation_filter_pushdown`), and the proof that it keeps the rows.

Before the plan is cut into single-site parts, each conjunct of a filter directly over a join moves
to the join input whose columns it reads, so that it can run inside that input's remote part:

- an inner join: to the left input when it reads only left columns, else to the right input when it
  reads only right columns;
- a LEFT, semi, or anti join: to the left input when it reads only left columns. Never into the
  null-supplying input of a LEFT join, nor into the right (build) input of a semi or anti join;
- a RIGHT or FULL join: nowhere.

A conjunct that moves nowhere stays in a filter above the join. A conjunct that reads both inputs of
an inner join also stays above (the engine's `PushDownFilters` makes it a join condition later); the
federated pass does not turn LEFT joins into inner joins (the engine's `outer_to_inner` does, after
the cut). The single-conjunct cases reuse the `Pushdown` model's proofs (`inner_left`, `left_left`,
`semi_left`, `anti_left`); `inner_right` is new here.

Filters over a filter merge, and the pass repeats below each join, so a conjunct moves down through
nested joins until it reaches a leaf or a join that stops it.
-/
import WvletFormal.Pushdown.Rule

namespace Wvlet.Federation

open Wvlet.Algebra
open Wvlet.Pushdown (readsOnly holds_merge_right)

/-- Where a conjunct over a join goes. -/
inductive Side where
  /-- A filter over the left input. -/
  | left
  /-- A filter over the right input. -/
  | right
  /-- It stays in a filter above the join. -/
  | above
  deriving DecidableEq, Repr

/-- The side for a conjunct `p` over a join of kind `k` whose inputs have the columns `L` and
`R`. A conjunct that reads no column reads only the left input. -/
def side (k : JoinKind) (L R : List Col) (p : Cond) : Side :=
  match k with
  | .inner => if readsOnly p L then .left else if readsOnly p R then .right else .above
  | .left | .semi | .anti => if readsOnly p L then .left else .above
  | .right | .full => .above

/-- A conjunction of filters: `filters [p, q] r` is `filter p (filter q r)`. -/
def filters (ps : List Cond) (r : Rel) : Rel := ps.foldr filter r

/-- The conjuncts of `ps` that go to side `s`, in their order. -/
def toSide (k : JoinKind) (L R : List Col) (s : Side) (ps : List Cond) : List Cond :=
  ps.filter fun p => side k L R p == s

/-! ### Filters commute -/

theorem filter_comm (p q : Cond) (r : Rel) : filter p (filter q r) = filter q (filter p r) := by
  unfold filter
  rw [List.filter_filter, List.filter_filter]
  congr 1
  funext x
  exact Bool.and_comm _ _

theorem filters_filter (ps : List Cond) (p : Cond) (r : Rel) :
    filters ps (filter p r) = filter p (filters ps r) := by
  induction ps with
  | nil => rfl
  | cons q ps ih => simp only [filters, List.foldr_cons] at ih ⊢; rw [ih, filter_comm]

theorem filters_append (ps qs : List Cond) (r : Rel) :
    filters (ps ++ qs) r = filters ps (filters qs r) := by
  simp [filters, List.foldr_append]

/-! ### One conjunct -/

/-- A conjunct over right columns moves into the right input of an inner join. -/
theorem inner_right (L R : List Col) (disj : ∀ c ∈ R, c ∉ L) (on p : Cond)
    (h : readsOnly p R = true) (ls rs : Rel) :
    innerJoin L on ls (filter p rs) = filter p (innerJoin L on ls rs) := by
  rw [← Wvlet.Pushdown.inner_cond]
  unfold innerJoin
  congr 1
  funext x
  unfold matchesOf filter
  rw [List.filter_filter]
  congr 2
  funext y
  rw [Cond.holds_and, holds_merge_right disj h]

theorem move_left {k : JoinKind} {L R : List Col} {p : Cond} (on : Cond)
    (h : side k L R p = .left) (ls rs : Rel) :
    join k L on (filter p ls) rs = filter p (join k L on ls rs) := by
  cases k with
  | inner =>
    by_cases hl : readsOnly p L = true
    · exact Wvlet.Pushdown.inner_left L on p hl ls rs
    · by_cases hr : readsOnly p R = true <;> simp [side, hl, hr] at h
  | left =>
    by_cases hl : readsOnly p L = true
    · exact Wvlet.Pushdown.left_left L on p hl ls rs
    · simp [side, hl] at h
  | semi => exact Wvlet.Pushdown.semi_left L on p ls rs
  | anti => exact Wvlet.Pushdown.anti_left L on p ls rs
  | right => simp [side] at h
  | full => simp [side] at h

theorem move_right {k : JoinKind} {L R : List Col} {p : Cond} (disj : ∀ c ∈ R, c ∉ L)
    (on : Cond) (h : side k L R p = .right) (ls rs : Rel) :
    join k L on ls (filter p rs) = filter p (join k L on ls rs) := by
  cases k with
  | inner =>
    by_cases hl : readsOnly p L = true
    · simp [side, hl] at h
    · by_cases hr : readsOnly p R = true
      · exact inner_right L R disj on p hr ls rs
      · simp [side, hl, hr] at h
  | left | semi | anti =>
    by_cases hl : readsOnly p L = true <;> simp [side, hl] at h
  | right => simp [side] at h
  | full => simp [side] at h

/-! ### All conjuncts of one filter -/

theorem toSide_same {k : JoinKind} {L R : List Col} {p : Cond} {s : Side} (ps : List Cond)
    (h : side k L R p = s) : toSide k L R s (p :: ps) = p :: toSide k L R s ps := by
  simp [toSide, h]

theorem toSide_other {k : JoinKind} {L R : List Col} {p : Cond} {s : Side} (ps : List Cond)
    (h : side k L R p ≠ s) : toSide k L R s (p :: ps) = toSide k L R s ps := by
  simp [toSide, h]

theorem filters_cons (p : Cond) (ps : List Cond) (r : Rel) :
    filters (p :: ps) r = filter p (filters ps r) := rfl

/-- Splitting the conjuncts of a filter over a join into the two inputs and a filter above keeps
the rows, for every pair of inputs and every ON condition, NULLs included. The inputs' columns
must be disjoint. -/
theorem split_sound (k : JoinKind) (L R : List Col) (disj : ∀ c ∈ R, c ∉ L) (on : Cond) :
    ∀ (ps : List Cond) (ls rs : Rel),
      filters (toSide k L R .above ps)
          (join k L on (filters (toSide k L R .left ps) ls) (filters (toSide k L R .right ps) rs)) =
        filters ps (join k L on ls rs)
  | [], _, _ => rfl
  | p :: ps, ls, rs => by
    have ih := split_sound k L R disj on ps ls rs
    cases hs : side k L R p with
    | left =>
      rw [toSide_same ps hs, toSide_other ps (by simp [hs]), toSide_other ps (by simp [hs]),
        filters_cons, move_left on hs, filters_filter, ih, filters_cons]
    | right =>
      rw [toSide_same ps hs, toSide_other ps (by simp [hs]), toSide_other ps (by simp [hs]),
        filters_cons, move_right disj on hs, filters_filter, ih, filters_cons]
    | above =>
      rw [toSide_same ps hs, toSide_other ps (by simp [hs]), toSide_other ps (by simp [hs]),
        filters_cons, ih, filters_cons]

/-! ### Plans -/

/-- A connector name, or `engine` for the in-process engine. -/
abbrev Site := String

/-- The coordinator: the in-process wvlet engine. -/
def engine : Site := "engine"

/-- How a leaf names its table. -/
inductive Leaf where
  /-- A table qualified with a SQL connector's name (`TableScan.connectorName = some name`), or raw
  SQL or a model pinned to it with `in name`. -/
  | connector (name : Site)
  /-- An unqualified table: it belongs to the active connector. -/
  | unqualified
  /-- A table of a source connector (Slack): its rows come through `CatalogProvider.scan`. -/
  | source (name : String)
  /-- An imported database, an engine table, or a file: rows of the engine's machine. -/
  | engineLocal
  /-- `values` written in the query. -/
  | values
  deriving DecidableEq, Repr

/-- A plan of a federated statement. `remote s f` is a part the cut sends to site `s` whole, and
`ship s c` is the input `c`, evaluated first and inlined into site `s`'s query as `VALUES`
(small-side shipping, `Ship.lean`). A join records the columns of its inputs, `L` and `R`. -/
inductive Plan where
  | scan (leaf : Leaf) (rows : Rel)
  | filter (ps : List Cond) (c : Plan)
  | join (k : JoinKind) (L R : List Col) (on : Cond) (l r : Plan)
  | remote (s : Site) (f : Plan)
  | ship (s : Site) (c : Plan)

namespace Plan

/-- The rows of a plan. A remote part has the rows of its plan: the model leaves dialect
semantics (NaN, collation, decimal scale) to the correctness rules and the conformance suite. -/
def eval : Plan → Rel
  | .scan _ rows => rows
  | .filter ps c => filters ps c.eval
  | .join k L _ on l r => Wvlet.Algebra.join k L on l.eval r.eval
  | .remote _ f => f.eval
  | .ship _ c => c.eval

def size : Plan → Nat
  | .scan .. => 1
  | .filter _ c => c.size + 1
  | .join _ _ _ _ l r => l.size + r.size + 1
  | .remote _ f => f.size + 1
  | .ship _ c => c.size + 1

/-- Every join's input columns are disjoint, as they are after the typer names each column. -/
def WF : Plan → Prop
  | .scan .. => True
  | .filter _ c => c.WF
  | .join _ L R _ l r => (∀ c ∈ R, c ∉ L) ∧ l.WF ∧ r.WF
  | .remote _ f => f.WF
  | .ship _ c => c.WF

/-- The plan has no remote part yet: the input of the pass. -/
def NoRemote : Plan → Prop
  | .scan .. => True
  | .filter _ c => c.NoRemote
  | .join _ _ _ _ l r => l.NoRemote ∧ r.NoRemote
  | .remote .. => False
  | .ship _ c => c.NoRemote

end Plan

/-- A filter of `ps` over `c`, merged into `c` when `c` is a filter, and no filter for no
conjuncts. -/
def mkFilter (ps : List Cond) : Plan → Plan
  | .filter qs c => .filter (ps ++ qs) c
  | c => if ps.isEmpty then c else .filter ps c

theorem eval_mkFilter (ps : List Cond) (c : Plan) : (mkFilter ps c).eval = filters ps c.eval := by
  cases c <;> cases ps <;> simp [mkFilter, Plan.eval, filters]

theorem size_mkFilter (ps : List Cond) (c : Plan) : (mkFilter ps c).size ≤ c.size + 1 := by
  cases c <;> cases ps <;> simp [mkFilter, Plan.size]

theorem wf_mkFilter (ps : List Cond) (c : Plan) : (mkFilter ps c).WF ↔ c.WF := by
  cases c <;> cases ps <;> simp [mkFilter, Plan.WF]

theorem noRemote_mkFilter (ps : List Cond) (c : Plan) : (mkFilter ps c).NoRemote ↔ c.NoRemote := by
  cases c <;> cases ps <;> simp [mkFilter, Plan.NoRemote]

/-- The pass: merge stacked filters, split a filter over a join into its inputs (`side`), and
repeat below. -/
def pushdown : Plan → Plan
  | .filter ps (.filter qs c) => pushdown (.filter (ps ++ qs) c)
  | .filter ps (.join k L R on l r) =>
    mkFilter (toSide k L R .above ps)
      (.join k L R on (pushdown (mkFilter (toSide k L R .left ps) l))
        (pushdown (mkFilter (toSide k L R .right ps) r)))
  | .filter ps c => mkFilter ps (pushdown c)
  | .join k L R on l r => .join k L R on (pushdown l) (pushdown r)
  | .remote s f => .remote s (pushdown f)
  | .scan leaf rows => .scan leaf rows
  | .ship s c => .ship s c
termination_by t => t.size
decreasing_by
  all_goals simp only [Plan.size]
  all_goals first
    | omega
    | (have := size_mkFilter (toSide k L R .left ps) l; omega)
    | (have := size_mkFilter (toSide k L R .right ps) r; omega)

/-- The pass keeps the rows of every well-formed plan. -/
theorem pushdown_sound (t : Plan) (wf : t.WF) : (pushdown t).eval = t.eval := by
  induction t using pushdown.induct with
  | case1 ps qs c ih =>
    rw [pushdown, ih (by simpa [Plan.WF] using wf)]
    simp [Plan.eval, filters_append]
  | case2 ps k L R on l r ihl ihr =>
    obtain ⟨disj, wl, wr⟩ := wf
    rw [pushdown, eval_mkFilter]
    simp only [Plan.eval]
    rw [ihl ((wf_mkFilter _ _).mpr wl), ihr ((wf_mkFilter _ _).mpr wr), eval_mkFilter,
      eval_mkFilter, split_sound k L R disj on]
  | case3 ps c hf hj ih =>
    rw [pushdown, eval_mkFilter, ih wf]
    · rfl
    · exact hf
    · exact hj
  | case4 k L R on l r ihl ihr =>
    obtain ⟨_, wl, wr⟩ := wf
    rw [pushdown]
    simp only [Plan.eval, ihl wl, ihr wr]
  | case5 s f ih =>
    rw [pushdown]
    simp only [Plan.eval, ih wf]
  | case6 leaf rows => rw [pushdown]
  | case7 s c => rw [pushdown]

theorem pushdown_noRemote (t : Plan) (h : t.NoRemote) : (pushdown t).NoRemote := by
  induction t using pushdown.induct with
  | case1 ps qs c ih => rw [pushdown]; exact ih h
  | case2 ps k L R on l r ihl ihr =>
    rw [pushdown, noRemote_mkFilter]
    exact ⟨ihl ((noRemote_mkFilter _ _).mpr h.1), ihr ((noRemote_mkFilter _ _).mpr h.2)⟩
  | case3 ps c hf hj ih =>
    rw [pushdown, noRemote_mkFilter]
    · exact ih h
    · exact hf
    · exact hj
  | case4 k L R on l r ihl ihr => rw [pushdown]; exact ⟨ihl h.1, ihr h.2⟩
  | case5 s f ih => exact absurd h id
  | case6 leaf rows => rw [pushdown]; trivial
  | case7 s c => rw [pushdown]; exact h

theorem pushdown_wf (t : Plan) (h : t.WF) : (pushdown t).WF := by
  induction t using pushdown.induct with
  | case1 ps qs c ih => rw [pushdown]; exact ih h
  | case2 ps k L R on l r ihl ihr =>
    rw [pushdown, wf_mkFilter]
    exact ⟨h.1, ihl ((wf_mkFilter _ _).mpr h.2.1), ihr ((wf_mkFilter _ _).mpr h.2.2)⟩
  | case3 ps c hf hj ih =>
    rw [pushdown, wf_mkFilter]
    · exact ih h
    · exact hf
    · exact hj
  | case4 k L R on l r ihl ihr => rw [pushdown]; exact ⟨h.1, ihl h.2.1, ihr h.2.2⟩
  | case5 s f ih => rw [pushdown]; exact ih h
  | case6 leaf rows => rw [pushdown]; trivial
  | case7 s c => rw [pushdown]; exact h

end Wvlet.Federation
