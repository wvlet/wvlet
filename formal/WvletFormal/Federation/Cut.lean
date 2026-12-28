/-
Licensed under the Apache License, Version 2.0.

Site labeling and the cut of a federated statement (`FederationPushdown` in the runner), and the
proofs that the cut keeps the rows and that its remote parts are maximal.

Each leaf gets a site (`leafSite`): a connector-qualified table its connector, an unqualified table
the active connector, and a source-connector table, an imported database, an engine table,
`values`, or a file the engine. Bottom-up, a node's site is its inputs' common site when the node
can run there (`pushable`), else the node is `mixed`. The engine runs everything; a SQL connector
runs a filter whose conjuncts are portable to it, and an inner, LEFT, semi, or anti join whose
condition is portable to it. Portability is a parameter (`portable`): which expressions a dialect
runs with the engine's meaning is outside the model. A condition calling a user-defined function
(`engineOnly`) is portable nowhere: only the engine's process holds the function, so a node with
such a condition never runs inside a remote part (`engineOnly_filter`, `engineOnly_join`).

The cut replaces each maximal subtree with a SQL connector's site by a `remote` part sent to that
connector; a subtree with the engine's site stays as it is, and the nodes above the parts run on the
engine. When the whole statement has one SQL connector's site, the cut sends it whole (`cut_root`,
R2 of the plan). `federate` runs the filter movement (`Split.lean`) first, so the parts carry the
filters that read only their columns.
-/
import WvletFormal.Federation.Split

namespace Wvlet.Federation

open Wvlet.Algebra

/-- The site of a leaf, `active` being the active connector (`engine` on an engine session). -/
def leafSite (active : Site) : Leaf → Site
  | .connector name => name
  | .unqualified => active
  | .source _ => engine
  | .engineLocal => engine
  | .values => engine

/-- Where a subtree can run whole. -/
inductive Label where
  | site (s : Site)
  | mixed
  deriving DecidableEq, Repr

/-- The join kinds a SQL connector's part may contain. -/
def pushableKind : JoinKind → Bool
  | .inner | .left | .semi | .anti => true
  | .right | .full => false

/-- The labeling and cut of one statement: the active connector, which conditions each
connector runs with the engine's meaning, and which conditions call user-defined functions, which
only the engine runs. -/
structure Sites where
  active : Site
  portable : Site → Cond → Bool
  engineOnly : Cond → Bool := fun _ => false

namespace Sites

variable (S : Sites)

/-- A SQL connector's site `s` evaluates condition `p` with the engine's meaning. -/
def runsCond (s : Site) (p : Cond) : Bool := !S.engineOnly p && S.portable s p

/-- Site `s` runs a filter of `ps`. -/
def filterOk (s : Site) (ps : List Cond) : Bool := s == engine || ps.all (S.runsCond s)

/-- Site `s` runs a join of kind `k` on `on`. -/
def joinOk (s : Site) (k : JoinKind) (on : Cond) : Bool :=
  s == engine || (pushableKind k && S.runsCond s on)

/-- Bottom-up labeling. A remote part keeps its site. -/
def label : Plan → Label
  | .scan leaf _ => .site (leafSite S.active leaf)
  | .filter ps c =>
    match label c with
    | .site s => if S.filterOk s ps then .site s else .mixed
    | .mixed => .mixed
  | .join k _ _ on l r =>
    match label l, label r with
    | .site s, .site s' => if s = s' ∧ S.joinOk s k on then .site s else .mixed
    | _, _ => .mixed
  | .remote s _ => .site s
  | .ship s _ => .site s

/-- A subtree whose label is a site: a remote part for a SQL connector, the subtree itself for the
engine. `inner` is what a mixed subtree becomes. -/
def cutAt (t inner : Plan) : Plan :=
  match S.label t with
  | .site s => if s = engine then t else .remote s t
  | .mixed => inner

/-- A filter with a condition calling a user-defined function runs only on the engine. -/
theorem engineOnly_filter {ps : List Cond} {c : Plan} {s : Site} {p : Cond}
    (h : S.label (.filter ps c) = .site s) (hp : p ∈ ps) (he : S.engineOnly p = true) :
    s = engine := by
  unfold label at h
  split at h
  · split at h
    · rename_i hok
      cases h
      unfold filterOk at hok
      cases hs : (s == engine) with
      | true => exact eq_of_beq hs
      | false =>
        simp only [hs, Bool.false_or, List.all_eq_true] at hok
        have := hok p hp
        simp [runsCond, he] at this
    · cases h
  · cases h

/-- A join on a condition calling a user-defined function runs only on the engine. -/
theorem engineOnly_join {k : JoinKind} {L R : List Col} {on : Cond} {l r : Plan} {s : Site}
    (h : S.label (.join k L R on l r) = .site s) (he : S.engineOnly on = true) :
    s = engine := by
  unfold label at h
  split at h
  · split at h
    · rename_i hok
      cases h
      have hj := hok.2
      unfold joinOk at hj
      cases hs : (s == engine) with
      | true => exact eq_of_beq hs
      | false =>
        rw [hs, Bool.false_or] at hj
        simp [runsCond, he] at hj
    · cases h
  · cases h

/-- The cut: every maximal subtree with a SQL connector's site becomes a remote part. -/
def cut : Plan → Plan
  | .filter ps c => S.cutAt (.filter ps c) (.filter ps (cut c))
  | .join k L R on l r => S.cutAt (.join k L R on l r) (.join k L R on (cut l) (cut r))
  | t => S.cutAt t t

/-- The federated plan: filter movement, then the cut. -/
def federate (t : Plan) : Plan := S.cut (pushdown t)

/-! ### The cut keeps the rows -/

theorem eval_cutAt (t inner : Plan) (h : inner.eval = t.eval) : (S.cutAt t inner).eval = t.eval := by
  unfold cutAt
  split
  · split
    · rfl
    · rfl
  · exact h

theorem cut_sound : ∀ t : Plan, (S.cut t).eval = t.eval
  | .filter ps c => by
    unfold cut
    exact S.eval_cutAt _ _ (by simp [Plan.eval, cut_sound c])
  | .join k L R on l r => by
    unfold cut
    exact S.eval_cutAt _ _ (by simp [Plan.eval, cut_sound l, cut_sound r])
  | .scan .. => by unfold cut; exact S.eval_cutAt _ _ rfl
  | .remote .. => by unfold cut; exact S.eval_cutAt _ _ rfl
  | .ship .. => by unfold cut; exact S.eval_cutAt _ _ rfl

/-- The federated plan has the rows of the statement. -/
theorem federate_sound (t : Plan) (wf : t.WF) : (S.federate t).eval = t.eval := by
  rw [federate, cut_sound, pushdown_sound t wf]

/-- A statement whose site is one SQL connector runs there whole (R2). -/
theorem cut_root {t : Plan} {s : Site} (h : S.label t = .site s) (hs : s ≠ engine) :
    S.cut t = .remote s t := by
  have key : S.cutAt t = fun _ => .remote s t := by
    funext inner
    simp [cutAt, h, hs]
  cases t <;> (unfold cut; rw [key])

/-! ### The parts are maximal -/

theorem label_cutAt (t inner : Plan) (h : S.label t = .mixed → S.label inner = .mixed) :
    S.label (S.cutAt t inner) = S.label t := by
  unfold cutAt
  split
  · rename_i s hl
    split
    · rfl
    · simp [label, hl]
  · rename_i hl
    rw [hl]
    exact h hl

/-- The cut keeps every node's label. -/
theorem label_cut : ∀ t : Plan, S.label (S.cut t) = S.label t
  | .filter ps c => by
    unfold cut
    refine S.label_cutAt _ _ fun h => ?_
    simpa [label, label_cut c] using h
  | .join k L R on l r => by
    unfold cut
    refine S.label_cutAt _ _ fun h => ?_
    simpa [label, label_cut l, label_cut r] using h
  | .scan .. => by unfold cut; exact S.label_cutAt _ _ id
  | .remote .. => by unfold cut; exact S.label_cutAt _ _ id
  | .ship .. => by unfold cut; exact S.label_cutAt _ _ id

/-- The shape of a cut plan: the nodes outside the parts are mixed, so no part can grow into its
parent; each part is a SQL connector's subtree; and every other leaf is in a subtree with the
engine's site. -/
inductive Maximal : Plan → Prop
  | engine {t : Plan} : S.label t = .site engine → t.NoRemote → Maximal t
  | remote {s : Site} {f : Plan} : S.label f = .site s → s ≠ engine → f.NoRemote →
      Maximal (.remote s f)
  | filter {ps : List Cond} {c : Plan} : S.label (.filter ps c) = .mixed → Maximal c →
      Maximal (.filter ps c)
  | join {k : JoinKind} {L R : List Col} {on : Cond} {l r : Plan} :
      S.label (.join k L R on l r) = .mixed → Maximal l → Maximal r →
      Maximal (.join k L R on l r)

theorem maximal_cutAt {t inner : Plan} (nr : t.NoRemote)
    (h : S.label t = .mixed → S.Maximal inner) : S.Maximal (S.cutAt t inner) := by
  unfold cutAt
  split
  · rename_i s hl
    split
    · rename_i he
      exact .engine (he ▸ hl) nr
    · rename_i he
      exact .remote hl he nr
  · rename_i hl
    exact h hl

theorem cut_maximal : ∀ t : Plan, t.NoRemote → S.Maximal (S.cut t)
  | .filter ps c, nr => by
    unfold cut
    refine S.maximal_cutAt nr fun h => .filter ?_ (cut_maximal c nr)
    simpa [label, S.label_cut c] using h
  | .join k L R on l r, nr => by
    unfold cut
    refine S.maximal_cutAt nr fun h => .join ?_ (cut_maximal l nr.1) (cut_maximal r nr.2)
    simpa [label, S.label_cut l, S.label_cut r] using h
  | .scan leaf rows, nr => by
    unfold cut
    refine S.maximal_cutAt nr fun h => ?_
    simp [label] at h
  | .remote .., nr => absurd nr id
  | .ship s c, nr => by
    unfold cut
    refine S.maximal_cutAt nr fun h => ?_
    simp [label] at h

theorem federate_maximal (t : Plan) (nr : t.NoRemote) : S.Maximal (S.federate t) :=
  S.cut_maximal _ (pushdown_noRemote t nr)

end Sites

end Wvlet.Federation
