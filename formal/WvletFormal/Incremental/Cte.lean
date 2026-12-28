/-
Licensed under the Apache License, Version 2.0.

The `with` clause of an incremental model. A full build evaluates each CTE and runs the query's body
over their rows, while a refresh plans the delta of the query with each CTE inlined where it is read
(`IncrementalQuery` in Scala).

`d` gives the query each name of the body reads: the CTE's definition, or `scan s` for a table.
`eval_inline`: inlining keeps the rows, however often a CTE is read. `inline_inline`: so does inlining
a CTE that reads earlier ones. `cte_refresh_correct`: refreshing the table with the delta terms of the
inlined query equals rebuilding the query with its CTEs evaluated.

Names are resolved before this model: a CTE that reads its own name or a later CTE's, and a name
defined twice, aren't inlined by the build, and neither is a definition whose rows change between two
evaluations, as a volatile function makes the model `full`.
-/
import WvletFormal.Incremental.Join

namespace Wvlet.Incremental

namespace JQuery

variable {σ τ ρ α : Type}

/-- The query with each name it reads replaced by that name's definition. -/
def inline (d : τ → JQuery σ α) : JQuery τ α → JQuery σ α
  | scan s => d s
  | filter p q => filter p (inline d q)
  | project f q => project f (inline d q)
  | unionAll l r => unionAll (inline d l) (inline d r)
  | join f l r => join f (inline d l) (inline d r)
  | leftJoin f pad l r => leftJoin f pad (inline d l) (inline d r)
  | empty => empty

/-- The inlined query gives the rows of the body over the definitions' rows. -/
theorem eval_inline (env : σ → List α) (d : τ → JQuery σ α) (q : JQuery τ α) :
    eval env (inline d q) = eval (fun s => eval env (d s)) q := by
  induction q with
  | scan s => rfl
  | filter p q ih => simp only [inline, eval, ih]
  | project f q ih => simp only [inline, eval, ih]
  | unionAll l r ihl ihr => simp only [inline, eval, ihl, ihr]
  | join f l r ihl ihr => simp only [inline, eval, ihl, ihr]
  | leftJoin f pad l r ihl ihr => simp only [inline, eval, ihl, ihr]
  | empty => rfl

/-- Inlining definitions into definitions first gives the same query. -/
theorem inline_inline (d : τ → JQuery σ α) (e : ρ → JQuery τ α) (q : JQuery ρ α) :
    inline d (inline e q) = inline (fun s => inline d (e s)) q := by
  induction q with
  | scan s => rfl
  | filter p q ih => simp only [inline, ih]
  | project f q ih => simp only [inline, ih]
  | unionAll l r ihl ihr => simp only [inline, ihl, ihr]
  | join f l r ihl ihr => simp only [inline, ihl, ihr]
  | leftJoin f pad l r ihl ihr => simp only [inline, ihl, ihr]
  | empty => rfl

end JQuery

open JQuery

variable {σ τ α : Type} [DecidableEq α]

/--
A refresh by the delta terms of the inlined query equals a full rebuild of the query whose CTEs are
evaluated first, and the apply never fails (`join_refresh_correct` of the inlined query).
-/
theorem cte_refresh_correct (d : τ → JQuery σ α) (q : JQuery τ α)
    (old new kept added retired : σ → List α)
    (hold : ∀ s, (old s).Perm (kept s ++ retired s))
    (hnew : ∀ s, (new s).Perm (kept s ++ added s)) (t : List α)
    (ht : ∀ b, t.count b = (eval (fun s => eval old (d s)) q).count b) :
    ∃ t', apply t (change (evalSide (termEnv old new added retired) true (terms (inline d q)))
        (evalSide (termEnv old new added retired) false (terms (inline d q)))) = some t' ∧
      ∀ b, t'.count b = (eval (fun s => eval new (d s)) q).count b := by
  have h := join_refresh_correct (inline d q) old new kept added retired hold hnew t
    (by simpa only [eval_inline] using ht)
  simpa only [eval_inline] using h

end Wvlet.Incremental
