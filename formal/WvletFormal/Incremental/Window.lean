/-
The time-window filter rule: a filter whose predicate reads the build's time (`current_date`,
`now()`), such as `where ts > current_date - 7 days`. A build binds the time to one value, recorded
in the model's state. When the time moves from the recorded value to the new one, the filter's
predicate moves from `p` to `r`. Rows entering the window (`r` and not `p`) and rows leaving it
(`p` and not `r`) are a change of the filter's output, so the query's change is its delta over that
change, with every other source unchanged.

The filter is a placeholder source `u` whose rows are the filtered rows `xs.filter p` (old) or
`xs.filter r` (new). `window_change`: the new rows are the old rows plus the entering rows, minus
the leaving rows. `window_correct`: for any query of `Join.lean` (scans, filters, projections,
`union all`, and inner joins) reading the filter once, the new result is the old result plus the
delta of the window's change; `window_terms` gives that delta as the delta plan's terms
(`JQuery.terms`), with every source read at its old version. A source change at the same build is
the delta of `delta_correct` with the new time, so the two compose.
-/
import WvletFormal.Incremental.ZSet
import WvletFormal.Incremental.Join
import WvletFormal.Incremental.Aggregate

namespace Wvlet.Incremental

section Window

open JQuery

variable {σ α : Type} [DecidableEq σ] [DecidableEq α]

/-- The rows entering the window (`r` and not `p`) inserted, and the rows leaving it deleted. -/
def windowChange (xs : List α) (p r : α → Bool) : ZSet α :=
  change (xs.filter fun a => r a && !p a) (xs.filter fun a => p a && !r a)

omit [DecidableEq σ] in
/-- The rows of the new window are the rows of the old window plus the window's change. -/
theorem window_change (xs : List α) (p r : α → Bool) :
    ZEq (ofBag (xs.filter r)) (ofBag (xs.filter p) ++ windowChange xs p r) := by
  intro b
  simp only [windowChange, change, weight_append, weight_neg, weight_ofBag, count_filter_ite]
  cases hp : p b <;> cases hr : r b <;> simp <;> omega

/-- The environment with source `u` bound to `v`. -/
def bindZ (env : σ → ZSet α) (u : σ) (v : ZSet α) : σ → ZSet α := fun s =>
  if s = u then v else env s

/--
Moving the window of the filter read as source `u` changes the query's result by the query's
delta over the window's change, with every other source unchanged.
-/
theorem window_correct (q : JQuery σ α) (env : σ → ZSet α) (u : σ) (xs : List α)
    (p r : α → Bool) :
    ZEq (evalZ (bindZ env u (ofBag (xs.filter r))) q)
      (evalZ (bindZ env u (ofBag (xs.filter p))) q ++
        delta (bindZ env u (ofBag (xs.filter p))) (bindZ env u (ofBag (xs.filter r)))
          (bindZ (fun _ => []) u (windowChange xs p r)) q) := by
  apply JQuery.delta_correct
  intro s
  by_cases hs : s = u
  · subst hs; simp only [bindZ, ↓reduceIte]; exact window_change xs p r
  · simp only [bindZ, hs, ↓reduceIte, List.append_nil]; exact ZEq.refl _

/-- The window's delta is the delta plan's terms over the rows entering and leaving the window. -/
theorem window_terms (q : JQuery σ α) (env : σ → ZSet α) (u : σ) (xs : List α)
    (p r : α → Bool) :
    ZEq (evalTerms (termEnvZ (bindZ env u (ofBag (xs.filter p)))
        (bindZ env u (ofBag (xs.filter r)))
        (bindZ (fun _ => []) u (ofBag (xs.filter fun a => r a && !p a)))
        (bindZ (fun _ => []) u (ofBag (xs.filter fun a => p a && !r a)))) (terms q))
      (delta (bindZ env u (ofBag (xs.filter p))) (bindZ env u (ofBag (xs.filter r)))
        (bindZ (fun _ => []) u (windowChange xs p r)) q) := by
  have h : (fun s => bindZ (fun _ => []) u (ofBag (xs.filter fun a => r a && !p a)) s ++
      neg (bindZ (fun _ => []) u (ofBag (xs.filter fun a => p a && !r a)) s)) =
        bindZ (fun _ => []) u (windowChange xs p r) := by
    funext s
    by_cases hs : s = u <;> simp [bindZ, hs, windowChange, change, neg]
  rw [← h]
  exact terms_correct _ _ _ _ q

end Window

end Wvlet.Incremental
