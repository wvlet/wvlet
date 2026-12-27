/-
Licensed under the Apache License, Version 2.0.

Small-side shipping (`FederationShipping` in the runner, toggle `federation_ship_small_side`), and
the proofs that it keeps the rows, that a shipped join runs in its remote part, and that only rows
allowed to leave their site are shipped.

After filter movement and before the cut, bottom-up, a join whose one input runs on a SQL
connector's site `s` and whose other input runs whole on another site gets that other input
evaluated first and inlined into `s`'s query as typed `VALUES` (`ship s c`). The join then has
both inputs on `s`, so the cut puts it, and the nodes above it that `s` runs, into `s`'s part.

An input ships when:

- the join kind allows that side: the right input of an inner, LEFT, semi, or anti join, and the
  left input of an inner, semi, or anti join. The preserved input of a LEFT join stays, so the
  part never drops its rows;
- `s` runs the join (`joinOk`), so the shipment moves the join into the part;
- its rows may go to `s` (`ships`, the data boundary): `values` always, since the query's author wrote
  them, rows of engine tables, imported databases, and files only when `s` accepts them
  (`acceptLocalRows`), and rows of a source connector or another SQL connector only with that
  connector's `shipRows`;
- its rows fit (`fits`): at most `ShipMaxRows` rows and `ShipMaxBytes` of SQL text, decided from
  the evaluated rows at run time. Rendering rows as dialect literals is outside the model.

The right input is tried first. An input that doesn't ship leaves the join as it was, so the engine
joins it, as without shipping.
-/
import WvletFormal.Federation.Cut

namespace Wvlet.Federation

open Wvlet.Algebra

/-- The shipping rules of a statement: which connectors' rows may ship (the profile's `shipRows`),
which connectors take the engine's rows (their `acceptLocalRows`), and whether evaluated rows fit the
inline limits. -/
structure Shipping where
  shipRows : String → Bool
  acceptLocalRows : Site → Bool
  fits : Rel → Bool

/-- The join kinds whose right input may ship into the left input's site. -/
def shipsRight : JoinKind → Bool
  | .inner | .left | .semi | .anti => true
  | .right | .full => false

/-- The join kinds whose left input may ship into the right input's site: not a LEFT join, whose
left input is the preserved one. -/
def shipsLeft : JoinKind → Bool
  | .inner | .semi | .anti => true
  | .left | .right | .full => false

namespace Sites

variable (S : Sites) (sh : Shipping)

/-- The rows of a leaf may go to site `s`: `values` always; an engine table or a file only when `s`
accepts local rows; a source connector's or another SQL connector's rows only with its `shipRows`. -/
def leafShips (s : Site) : Leaf → Bool
  | .values => true
  | .source n => sh.shipRows n
  | leaf =>
    let o := leafSite S.active leaf
    if o == engine then sh.acceptLocalRows s else o == s || sh.shipRows o

/-- Every row of the plan may go to site `s` (the data boundary). -/
def ships (s : Site) : Plan → Bool
  | .scan leaf _ => S.leafShips sh s leaf
  | .filter _ c => ships s c
  | .join _ _ _ _ l r => ships s l && ships s r
  | .remote _ _ => false
  | .ship _ c => ships s c

/-- Input `c` may ship into site `s`'s part: it runs whole on another site, its rows may go to
`s`, and they fit. -/
def canShip (s : Site) (c : Plan) : Bool :=
  match S.label c with
  | .site o => o != s && S.ships sh s c && sh.fits c.eval
  | .mixed => false

/-- The site whose part takes a join's right input, if it ships there. -/
def intoLeft (k : JoinKind) (on : Cond) (l r : Plan) : Option Site :=
  match S.label l with
  | .site s =>
    if s != engine && shipsRight k && S.joinOk s k on && S.canShip sh s r then some s else none
  | .mixed => none

/-- The site whose part takes a join's left input, if it ships there. -/
def intoRight (k : JoinKind) (on : Cond) (l r : Plan) : Option Site :=
  match S.label r with
  | .site s =>
    if s != engine && shipsLeft k && S.joinOk s k on && S.canShip sh s l then some s else none
  | .mixed => none

/-- A join with the input that ships replaced by its shipment: the right one first. -/
def shipJoin (k : JoinKind) (L R : List Col) (on : Cond) (l r : Plan) : Plan :=
  match S.intoLeft sh k on l r with
  | some s => .join k L R on l (.ship s r)
  | none =>
    match S.intoRight sh k on l r with
    | some s => .join k L R on (.ship s l) r
    | none => .join k L R on l r

/-- The pass, bottom-up, so that a shipped join can take the next input above it. -/
def ship : Plan → Plan
  | .filter ps c => .filter ps (ship c)
  | .join k L R on l r => S.shipJoin sh k L R on (ship l) (ship r)
  | t => t

/-- The federated plan with shipping: filter movement, shipping, then the cut. -/
def federateShipping (t : Plan) : Plan := S.cut (S.ship sh (pushdown t))

/-! ### Shipping keeps the rows -/

theorem eval_shipJoin (k : JoinKind) (L R : List Col) (on : Cond) (l r : Plan) :
    (S.shipJoin sh k L R on l r).eval = Wvlet.Algebra.join k L on l.eval r.eval := by
  unfold shipJoin
  split
  · rfl
  · split <;> rfl

theorem ship_sound : ∀ t : Plan, (S.ship sh t).eval = t.eval
  | .filter ps c => by simp [ship, Plan.eval, ship_sound c]
  | .join k L R on l r => by
    simp only [ship, eval_shipJoin, Plan.eval, ship_sound l, ship_sound r]
  | .scan .. => rfl
  | .remote .. => rfl
  | .ship .. => rfl

/-- The federated plan with shipping has the rows of the statement. -/
theorem federateShipping_sound (t : Plan) (wf : t.WF) : (S.federateShipping sh t).eval = t.eval :=
  by rw [federateShipping, cut_sound, ship_sound, pushdown_sound t wf]

/-! ### A shipped join runs in its part -/

/-- When a join's right input ships into the left input's site, the join runs on that site. -/
theorem label_shipJoin_left {k : JoinKind} {L R : List Col} {on : Cond} {l r : Plan} {s : Site}
    (h : S.intoLeft sh k on l r = some s) : S.label (S.shipJoin sh k L R on l r) = .site s := by
  unfold shipJoin
  rw [h]
  unfold intoLeft at h
  split at h
  · rename_i s' hl
    split at h
    · rename_i hc
      cases h
      simp only [Bool.and_eq_true] at hc
      simp [label, hl, hc.1.2]
    · cases h
  · cases h

/-- When a join's left input ships into the right input's site, the join runs on that site. -/
theorem label_shipJoin_right {k : JoinKind} {L R : List Col} {on : Cond} {l r : Plan} {s : Site}
    (hl : S.intoLeft sh k on l r = none) (h : S.intoRight sh k on l r = some s) :
    S.label (S.shipJoin sh k L R on l r) = .site s := by
  unfold shipJoin
  rw [hl, h]
  unfold intoRight at h
  split at h
  · rename_i s' hr
    split at h
    · rename_i hc
      cases h
      simp only [Bool.and_eq_true] at hc
      simp [label, hr, hc.1.2]
    · cases h
  · cases h

/-! ### The cut of a shipped plan is maximal -/

theorem noRemote_shipJoin {k : JoinKind} {L R : List Col} {on : Cond} {l r : Plan}
    (hl : l.NoRemote) (hr : r.NoRemote) : (S.shipJoin sh k L R on l r).NoRemote := by
  unfold shipJoin
  split
  · exact ⟨hl, hr⟩
  · split
    · exact ⟨hl, hr⟩
    · exact ⟨hl, hr⟩

theorem ship_noRemote : ∀ t : Plan, t.NoRemote → (S.ship sh t).NoRemote
  | .filter _ c, h => ship_noRemote c h
  | .join .., h => S.noRemote_shipJoin sh (ship_noRemote _ h.1) (ship_noRemote _ h.2)
  | .scan .., h => h
  | .remote .., h => h
  | .ship .., h => h

theorem federateShipping_maximal (t : Plan) (nr : t.NoRemote) :
    S.Maximal (S.federateShipping sh t) :=
  S.cut_maximal _ (S.ship_noRemote sh _ (pushdown_noRemote t nr))

/-! ### Only rows allowed to go to a site ship there -/

/-- Every shipment of the plan holds rows that may go to its site. -/
def ShipsAllowed : Plan → Prop
  | .scan .. => True
  | .filter _ c => ShipsAllowed c
  | .join _ _ _ _ l r => ShipsAllowed l ∧ ShipsAllowed r
  | .remote _ f => ShipsAllowed f
  | .ship s c => S.ships sh s c = true ∧ ShipsAllowed c

theorem canShip_ships {s : Site} {c : Plan} (h : S.canShip sh s c = true) :
    S.ships sh s c = true := by
  unfold canShip at h
  split at h
  · simp only [Bool.and_eq_true] at h
    exact h.1.2
  · cases h

theorem allowed_shipJoin {k : JoinKind} {L R : List Col} {on : Cond} {l r : Plan}
    (hl : S.ShipsAllowed sh l) (hr : S.ShipsAllowed sh r) :
    S.ShipsAllowed sh (S.shipJoin sh k L R on l r) := by
  unfold shipJoin
  split
  · rename_i s h
    unfold intoLeft at h
    split at h
    · split at h
      · rename_i hc
        cases h
        simp only [Bool.and_eq_true] at hc
        exact ⟨hl, S.canShip_ships sh hc.2, hr⟩
      · cases h
    · cases h
  · split
    · rename_i s h
      unfold intoRight at h
      split at h
      · split at h
        · rename_i hc
          cases h
          simp only [Bool.and_eq_true] at hc
          exact ⟨⟨S.canShip_ships sh hc.2, hl⟩, hr⟩
        · cases h
      · cases h
    · exact ⟨hl, hr⟩

/-- Shipping a plan without shipments ships only rows that may go to the receiving site: the engine's
rows ship only into a connector with `acceptLocalRows`, and a source connector's or another SQL
connector's rows only with its `shipRows`. -/
theorem ship_allowed : ∀ t : Plan, S.ShipsAllowed sh t → S.ShipsAllowed sh (S.ship sh t)
  | .filter _ c, h => ship_allowed c h
  | .join .., h => S.allowed_shipJoin sh (ship_allowed _ h.1) (ship_allowed _ h.2)
  | .scan .., h => h
  | .remote .., h => h
  | .ship .., h => h

/-- By default (no connector accepts local rows), a plan reading an engine table doesn't ship. -/
theorem engineLocal_stays {s : Site} (rows : Rel) (h : sh.acceptLocalRows s = false) :
    S.canShip sh s (.scan .engineLocal rows) = false := by
  simp [canShip, label, ships, leafShips, leafSite, h]

end Sites

end Wvlet.Federation
