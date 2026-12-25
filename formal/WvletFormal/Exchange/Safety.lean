/-
Licensed under the Apache License, Version 2.0.

What the exchange protocol guarantees, under any interleaving of attempts, losses, spills, stale
fetches, and commits:

- `exactly_once_in_order`: with deterministic output, the consumer holds each page exactly once,
  in order, across retries, replays, attempt switches, and spill tiers.
- `no_page_lost`: an alive attempt can serve every page it produced and hasn't released, from
  memory or its spool, and under `local` / `durable` every page it produced. Only
  `exactly_once_in_order` needs deterministic output; the others hold for any producer.
- `never_gone`: under `local` and `durable`, no fetch answers *gone*.
- `fetch_progress` and `produce_never_blocks`: a fetch at the consumer's token from an attempt
  that has the page advances the consumer; producing never waits for the consumer.
- `marker_stable` and `committed_finished`: the first commit wins and is never replaced; the
  committed attempt produced every page.
-/
import WvletFormal.Exchange.Protocol

namespace Wvlet.Exchange

/-! ## The consumer's accept rule -/

theorem accept_prefix (g : Nat → Nat) (st : Nat × List Nat) (s : Nat)
    (h : st.2 = (List.range st.1).map g) :
    (accept g st s).2 = (List.range (accept g st s).1).map g := by
  unfold accept
  split
  · next he => simp [h, List.range_succ, he]
  · exact h

theorem foldl_accept_prefix (g : Nat → Nat) (l : List Nat) :
    ∀ st : Nat × List Nat, st.2 = (List.range st.1).map g →
      (l.foldl (accept g) st).2 = (List.range (l.foldl (accept g) st).1).map g := by
  induction l with
  | nil => intro st h; exact h
  | cons x xs ih => intro st h; exact ih _ (accept_prefix g st x h)

theorem foldl_accept_le (g : Nat → Nat) (bound : Nat) (l : List Nat) (hl : ∀ x ∈ l, x < bound) :
    ∀ st : Nat × List Nat, st.1 ≤ bound → (l.foldl (accept g) st).1 ≤ bound := by
  induction l with
  | nil => intro st h; exact h
  | cons x xs ih =>
    intro st h
    apply ih (fun y hy => hl y (List.mem_cons_of_mem _ hy))
    unfold accept
    split
    · next he => have := hl x (List.mem_cons_self ..); omega
    · exact h

theorem foldl_accept_mono (g : Nat → Nat) (l : List Nat) :
    ∀ st : Nat × List Nat, st.1 ≤ (l.foldl (accept g) st).1 := by
  induction l with
  | nil => intro st; exact Nat.le_refl _
  | cons x xs ih =>
    intro st
    refine Nat.le_trans ?_ (ih _)
    unfold accept
    split <;> simp

/-- Accepting a list that starts with the consumer's token advances it. -/
theorem foldl_accept_advance (g : Nat → Nat) (rest : List Nat) (st : Nat × List Nat) :
    st.1 < ((st.1 :: rest).foldl (accept g) st).1 := by
  simp only [List.foldl_cons]
  refine Nat.lt_of_lt_of_le ?_ (foldl_accept_mono g rest _)
  simp [accept]

/-! ## Updating one attempt -/

theorem mem_update {α : Type} (l : List α) (i : Nat) (f : α → α) (y : α)
    (h : y ∈ update l i f) : y ∈ l ∨ ∃ x ∈ l, y = f x := by
  induction l generalizing i with
  | nil => simp [update] at h
  | cons x xs ih =>
    cases i with
    | zero =>
      simp only [update, List.mem_cons] at h
      rcases h with h | h
      · exact .inr ⟨x, List.mem_cons_self .., h⟩
      · exact .inl (List.mem_cons_of_mem _ h)
    | succ i =>
      simp only [update, List.mem_cons] at h
      rcases h with h | h
      · exact .inl (h ▸ List.mem_cons_self ..)
      · rcases ih i h with h | ⟨z, hz, e⟩
        · exact .inl (List.mem_cons_of_mem _ h)
        · exact .inr ⟨z, List.mem_cons_of_mem _ hz, e⟩

theorem getElem?_update {α : Type} (l : List α) (i j : Nat) (f : α → α) :
    (update l i f)[j]? = if i = j then (l[j]?).map f else l[j]? := by
  induction l generalizing i j with
  | nil => simp [update]
  | cons x xs ih =>
    cases i <;> cases j <;> simp [update, ih]

/-! ## Attempts -/

/-- The invariant of one attempt. -/
structure AInv (c : Config) (x : Attempt) : Prop where
  produced_le : x.produced ≤ c.pages
  mem_lt : ∀ v ∈ x.mem, v < x.produced
  spool_lt : ∀ v ∈ x.spool, v < x.produced
  /-- No page is lost while the attempt is alive: each unreleased page is in some tier. -/
  tiers : x.alive = true → ∀ v, x.released ≤ v → v < x.produced → v ∈ x.mem ∨ v ∈ x.spool
  /-- Write-behind: nothing is released, and the spool holds every page while it survives. -/
  writeBehind : c.level ≠ .volatile →
    x.released = 0 ∧ (x.alive = true ∨ c.level = .durable → ∀ v < x.produced, v ∈ x.spool)

theorem AInv.fresh (c : Config) : AInv c Attempt.fresh where
  produced_le := Nat.zero_le _
  mem_lt := by simp [Attempt.fresh]
  spool_lt := by simp [Attempt.fresh]
  tiers := by intro _ v _ h; simp [Attempt.fresh] at h
  writeBehind := by intro _; simp [Attempt.fresh]

theorem AInv.produce {c : Config} {x : Attempt} (h : AInv c x) : AInv c (x.produce c) := by
  have ⟨h1, h2, h3, h4, h5⟩ := h
  unfold Attempt.produce
  split
  · next hc =>
    obtain ⟨ha, hp⟩ := hc
    cases hl : c.level with
    | volatile =>
      simp only
      split
      · -- Below the acked token: released as it is made
        constructor
        · simp; omega
        · intro v hv; have := h2 v hv; simp; omega
        · intro v hv; have := h3 v hv; simp; omega
        · intro _ v hr hv; simp at hr hv; omega
        · intro hne; simp [hl] at hne
      · split
        · constructor
          · simp; omega
          · intro v hv; simp at hv; rcases hv with hv | hv
            · have := h2 v hv; simp; omega
            · simp at hv ⊢; omega
          · intro v hv; have := h3 v hv; simp; omega
          · intro _ v hr hv; simp at hv ⊢
            by_cases e : v = x.produced
            · exact .inl (.inr e)
            · rcases h4 ha v hr (by omega) with q | q
              · exact .inl (.inl q)
              · exact .inr q
          · intro hne; simp [hl] at hne
        · split
          · next hm =>
            constructor
            · simp; omega
            · intro v hv; simp [hm] at hv
            · intro v hv; simp at hv; rcases hv with hv | hv
              · have := h3 v hv; simp; omega
              · simp at hv ⊢; omega
            · intro _ v hr hv; simp at hv ⊢
              by_cases e : v = x.produced
              · exact .inr (.inr e)
              · rcases h4 ha v hr (by omega) with q | q
                · simp [hm] at q
                · exact .inr (.inl q)
            · intro hne; simp [hl] at hne
          · next o rest hm =>
            have hmo : ∀ v, v ∈ x.mem ↔ v = o ∨ v ∈ rest := by intro v; simp [hm]
            constructor
            · simp; omega
            · intro v hv; simp at hv; rcases hv with hv | hv
              · have := h2 v ((hmo v).2 (.inr hv)); simp; omega
              · simp at hv ⊢; omega
            · intro v hv; simp at hv; rcases hv with hv | hv
              · have := h3 v hv; simp; omega
              · have := h2 v ((hmo v).2 (.inl hv)); simp; omega
            · intro _ v hr hv; simp at hv ⊢
              by_cases e : v = x.produced
              · exact .inl (.inr e)
              · rcases h4 ha v hr (by omega) with q | q
                · rcases (hmo v).1 q with q | q
                  · exact .inr (.inr q)
                  · exact .inl (.inl q)
                · exact .inr (.inl q)
            · intro hne; simp [hl] at hne
    | disk | durable =>
      have hw := h5 (by simp [hl])
      have hmem : ∀ v ∈ (if x.produced < x.acked then x.mem
          else if x.mem.length < c.cap then x.mem ++ [x.produced]
          else match x.mem with
            | [] => []
            | _ :: rest => rest ++ [x.produced]), v ∈ x.mem ∨ v = x.produced := by
        intro v hv
        split at hv
        · exact .inl hv
        · split at hv
          · simpa using hv
          · split at hv
            · simp at hv
            · next o rest hm =>
              simp at hv
              rcases hv with hv | hv
              · exact .inl (by simp [hm, hv])
              · exact .inr hv
      constructor
      · simp; omega
      · intro v hv
        rcases hmem v hv with q | q
        · have := h2 v q; simp; omega
        · simp; omega
      · intro v hv; simp at hv; rcases hv with hv | hv
        · have := h3 v hv; simp; omega
        · simp; omega
      · intro _ v _ hv; simp at hv
        right; simp
        by_cases e : v = x.produced
        · exact .inr e
        · exact .inl (hw.2 (.inl ha) v (by omega))
      · intro _
        refine ⟨hw.1, ?_⟩
        intro _ v hv; simp at hv ⊢
        by_cases e : v = x.produced
        · exact .inr e
        · exact .inl (hw.2 (.inl ha) v (by omega))
  · exact h

theorem AInv.spill {c : Config} {x : Attempt} (h : AInv c x) : AInv c (x.spill c) := by
  have ⟨h1, h2, h3, h4, h5⟩ := h
  unfold Attempt.spill
  split
  · next ha =>
    cases hl : c.level with
    | volatile =>
      simp only
      constructor
      · exact h1
      · simp
      · intro v hv; simp at hv; rcases hv with hv | hv
        · exact h3 v hv
        · exact h2 v hv
      · intro _ v hr hv
        rcases h4 ha v hr hv with q | q
        · exact .inr (by simp [q])
        · exact .inr (by simp [q])
      · intro hne; simp [hl] at hne
    | disk | durable =>
      simp only
      have hw := h5 (by simp [hl])
      constructor
      · exact h1
      · simp
      · exact h3
      · intro _ v _ hv; exact .inr (hw.2 (.inl ha) v hv)
      · intro _; exact hw
  · exact h

theorem AInv.lose {c : Config} {x : Attempt} (h : AInv c x) : AInv c (x.lose c) := by
  have ⟨h1, h2, h3, h4, h5⟩ := h
  unfold Attempt.lose
  constructor
  · exact h1
  · simp
  · intro v hv; simp only at hv; split at hv
    · exact h3 v hv
    · simp at hv
  · intro ha; simp at ha
  · intro hne
    refine ⟨(h5 hne).1, ?_⟩
    intro hd v hv
    simp only at hd ⊢
    rcases hd with hd | hd
    · simp at hd
    · simp [hd]
      exact (h5 hne).2 (.inr hd) v hv

theorem AInv.ack {c : Config} {x : Attempt} (t : Nat) (h : AInv c x) : AInv c (x.ack c t) := by
  have ⟨h1, h2, h3, h4, h5⟩ := h
  unfold Attempt.ack
  split
  · next ha =>
    cases hl : c.level with
    | volatile =>
      simp only
      constructor
      · exact h1
      · intro v hv; simp at hv; exact h2 v hv.1
      · intro v hv; simp at hv; exact h3 v hv.1
      · intro _ v hr hv
        simp only at hr hv
        have ht : t ≤ v := by omega
        simp only [List.mem_filter, decide_eq_true_eq]
        rcases h4 ha v (by omega) hv with q | q
        · exact .inl ⟨q, ht⟩
        · exact .inr ⟨q, ht⟩
      · intro hne; simp [hl] at hne
    | disk | durable =>
      simp only
      have hw := h5 (by simp [hl])
      constructor
      · exact h1
      · intro v hv; simp at hv; exact h2 v hv.1
      · exact h3
      · intro _ v _ hv; exact .inr (hw.2 (.inl ha) v hv)
      · intro _; exact hw
  · exact h

theorem mem_takeWhile_pred {α : Type} {p : α → Bool} {v : α} :
    ∀ {l : List α}, v ∈ l.takeWhile p → p v = true
  | [], h => by simp at h
  | x :: xs, h => by
    simp only [List.takeWhile] at h
    split at h
    · next hx =>
      rcases List.mem_cons.mp h with e | h
      · exact e ▸ hx
      · exact mem_takeWhile_pred h
    · simp at h

/-- Every page an attempt serves is a page it produced. -/
theorem serve_lt {c : Config} {x : Attempt} (h : AInv c x) (t : Nat) :
    ∀ v ∈ x.serve c t, v < x.produced := by
  intro v hv
  have hr := mem_takeWhile_pred hv
  simp [Attempt.readable] at hr
  rcases hr with hr | hr
  · exact h.mem_lt v hr
  · exact h.spool_lt v hr

/-! ## The system -/

/-- The invariant of reachable systems. -/
structure Inv (c : Config) (gen : Nat → Nat → Nat) (s : Sys) : Prop where
  prefix_ : Det gen → s.received = (List.range s.next).map (gen 0)
  next_le : s.next ≤ c.pages
  attempts : ∀ x ∈ s.attempts, AInv c x
  marker : ∀ a, s.marker = some a → ∃ x, s.attempts[a]? = some x ∧ x.produced = c.pages

theorem Inv.init (c : Config) (gen : Nat → Nat → Nat) : Inv c gen Sys.init where
  prefix_ := fun _ => rfl
  next_le := Nat.zero_le _
  attempts := by simp [Sys.init]
  marker := by simp [Sys.init]

/-- Updating one attempt with an operation that keeps the invariant and a finished `produced`. -/
theorem Inv.update {c : Config} {gen : Nat → Nat → Nat} {s : Sys} (hinv : Inv c gen s) (a : Nat)
    (f : Attempt → Attempt) (hf : ∀ x ∈ s.attempts, AInv c (f x))
    (hp : ∀ x, x.produced = c.pages → (f x).produced = c.pages) :
    Inv c gen { s with attempts := Wvlet.Exchange.update s.attempts a f } where
  prefix_ := hinv.prefix_
  next_le := hinv.next_le
  attempts := by
    intro y hy
    rcases mem_update _ _ _ _ hy with hy | ⟨x, hx, e⟩
    · exact hinv.attempts y hy
    · exact e ▸ hf x hx
  marker := by
    intro b hb
    obtain ⟨x, hx, hpx⟩ := hinv.marker b hb
    simp only [getElem?_update, hx]
    split
    · exact ⟨f x, rfl, hp x hpx⟩
    · exact ⟨x, rfl, hpx⟩

theorem produce_produced (c : Config) (x : Attempt) (h : x.produced = c.pages) :
    (x.produce c).produced = c.pages := by
  unfold Attempt.produce; split
  · next hc => omega
  · exact h

theorem spill_produced (c : Config) (x : Attempt) : (x.spill c).produced = x.produced := by
  unfold Attempt.spill; split
  · split <;> rfl
  · rfl

theorem ack_produced (c : Config) (t : Nat) (x : Attempt) : (x.ack c t).produced = x.produced := by
  unfold Attempt.ack; split
  · split <;> rfl
  · rfl

theorem Inv.step {c : Config} {gen : Nat → Nat → Nat} {s : Sys} (e : Event)
    (hinv : Inv c gen s) : Inv c gen (e.step c gen s) := by
  unfold Event.step Event.apply
  split
  · exact hinv
  · cases e with
    | start =>
      refine ⟨hinv.prefix_, hinv.next_le, ?_, ?_⟩
      · intro y hy; simp at hy; rcases hy with hy | hy
        · exact hinv.attempts y hy
        · exact hy ▸ AInv.fresh c
      · intro b hb
        obtain ⟨x, hx, hpx⟩ := hinv.marker b hb
        exact ⟨x, by simp [List.getElem?_append_left (List.getElem?_eq_some_iff.mp hx).1, hx], hpx⟩
    | produce a =>
      exact hinv.update a _ (fun x hx => (hinv.attempts x hx).produce) (produce_produced c)
    | spill a =>
      exact hinv.update a _ (fun x hx => (hinv.attempts x hx).spill)
        (fun x hx => (spill_produced c x).trans hx)
    | lose a => exact hinv.update a _ (fun x hx => (hinv.attempts x hx).lose) (fun x hx => hx)
    | fetch a t =>
      simp only
      split
      · exact hinv
      · next x hx =>
        have hxm : x ∈ s.attempts := List.mem_of_getElem? hx
        have hax := hinv.attempts x hxm
        split
        · exact hinv
        · split
          · exact hinv
          · split
            · exact { hinv with }
            · have hu := hinv.update a (Attempt.ack c t) (fun y hy => (hinv.attempts y hy).ack t)
                (fun y hy => (ack_produced c t y).trans hy)
              refine ⟨?_, ?_, hu.attempts, hu.marker⟩
              · intro hdet
                have hg : gen a = gen 0 := funext fun v => hdet a 0 v
                simp only
                rw [hg]
                exact foldl_accept_prefix (gen 0) _ (s.next, s.received) (hinv.prefix_ hdet)
              · simp only
                apply foldl_accept_le _ c.pages _ _ _ hinv.next_le
                intro v hv
                have := serve_lt (hax.ack t) t v hv
                have := (hax.ack t).produced_le
                omega
    | loseConsumer =>
      exact ⟨fun _ => rfl, Nat.zero_le _, hinv.attempts, hinv.marker⟩
    | commit a =>
      simp only
      split
      · next x hx =>
        split
        · next hc =>
          split
          · exact ⟨hinv.prefix_, hinv.next_le, hinv.attempts, by
              intro b hb; simp at hb; subst hb; exact ⟨x, hx, hc.2⟩⟩
          · exact hinv
        · exact hinv
      · exact hinv

/-! ## Guarantees -/

variable {c : Config} {gen : Nat → Nat → Nat} {s : Sys}

theorem Reachable.inv (h : Reachable c gen s) : Inv c gen s := by
  induction h with
  | init => exact Inv.init c gen
  | step e _ ih => exact ih.step e

/--
The consumer holds each page exactly once, in order, whatever the interleaving of retries,
replays, stale fetches, attempt switches, spills, and losses.
-/
theorem exactly_once_in_order (hdet : Det gen) (h : Reachable c gen s) :
    s.received = (List.range s.next).map (gen 0) :=
  h.inv.prefix_ hdet

/-- A consumer at the last token holds every page, as any one attempt produces them. -/
theorem complete (hdet : Det gen) (h : Reachable c gen s) (hn : s.next = c.pages) (a : Nat) :
    s.received = (List.range c.pages).map (gen a) := by
  rw [exactly_once_in_order hdet h, hn]
  congr 1
  funext v
  exact hdet 0 a v

/--
No page is lost to spilling or acks: an alive attempt can serve every page it produced and has not
released, and under `local` and `durable` every page it produced; under `durable` the object store
keeps them after a loss, for the committed attempt's output.
-/
theorem no_page_lost (h : Reachable c gen s) (x : Attempt) (hx : x ∈ s.attempts) :
    (x.alive = true → ∀ v, x.released ≤ v → v < x.produced → x.readable v = true) ∧
    (c.level ≠ .volatile → x.alive = true ∨ c.level = .durable →
      ∀ v < x.produced, x.readable v = true) := by
  have hax := h.inv.attempts x hx
  constructor
  · intro ha v hr hv
    rcases hax.tiers ha v hr hv with q | q <;> simp [Attempt.readable, q]
  · intro hl hs v hv
    simp [Attempt.readable, (hax.writeBehind hl).2 hs v hv]

/-- Under `local` and `durable`, no fetch answers *gone*: a lost consumer always replays. -/
theorem never_gone (hl : c.level ≠ .volatile) (h : Reachable c gen s)
    (e : Event) : (e.apply c gen s).1 ≠ .gone := by
  have hinv := h.inv
  unfold Event.apply
  split
  · simp
  · cases e with
    | fetch a t =>
      simp only
      split
      · simp
      · next x hx =>
        have hr := ((hinv.attempts x (List.mem_of_getElem? hx)).writeBehind hl).1
        split
        · simp
        · split
          · simp
          · split
            · omega
            · simp
    | commit a =>
      simp only
      split
      · split
        · split <;> simp
        · simp
      · simp
    | _ => simp

/-- A fetch at the consumer's token from an attempt that has that page advances the consumer. -/
theorem fetch_progress (h : Reachable c gen s) (hf : s.failed = false)
    {a : Nat} {x : Attempt} (hx : s.attempts[a]? = some x) (ha : x.alive = true)
    (hn : s.next < x.produced) (hr : x.released ≤ s.next) (hb : 0 < c.batch) :
    s.next < ((Event.fetch a s.next).step c gen s).next := by
  have hinv := h.inv
  have hax := (hinv.attempts x (List.mem_of_getElem? hx)).ack s.next
  have halive : (x.ack c s.next).alive = true := by
    unfold Attempt.ack; simp only [ha, ite_true]; split <;> rfl
  have hrel : (x.ack c s.next).released ≤ s.next := by
    unfold Attempt.ack; simp only [ha, ite_true]; split
    · simp only; omega
    · exact hr
  have hread : (x.ack c s.next).readable s.next = true := by
    rcases hax.tiers halive s.next hrel (by rw [ack_produced]; exact hn) with q | q <;>
      simp [Attempt.readable, q]
  have hserve : (x.ack c s.next).serve c s.next =
      s.next :: (List.range' (s.next + 1) (c.batch - 1)).takeWhile (x.ack c s.next).readable := by
    unfold Attempt.serve
    rw [show c.batch = (c.batch - 1) + 1 by omega, List.range'_succ]
    simp [List.takeWhile, hread]
  simp only [Event.step, Event.apply, hf, hx, Bool.false_eq_true, ite_false, Nat.lt_irrefl, ha,
    Bool.not_true, Bool.false_and, hserve]
  have : ¬ s.next < x.released := by omega
  simp only [this, ite_false]
  exact foldl_accept_advance (gen a) _ (s.next, s.received)

/-- Producing never waits for the consumer: an alive, unfinished attempt always makes a page. -/
theorem produce_never_blocks (hf : s.failed = false) {a : Nat} {x : Attempt}
    (hx : s.attempts[a]? = some x) (ha : x.alive = true) (hp : x.produced < c.pages) :
    ((Event.produce a).step c gen s).attempts[a]? = some (x.produce c) ∧
      (x.produce c).produced = x.produced + 1 := by
  constructor
  · simp [Event.step, Event.apply, hf, getElem?_update, hx]
  · unfold Attempt.produce
    simp only [ha, hp, and_self, ite_true]
    split
    · split
      · rfl
      · split
        · rfl
        · split <;> rfl
    · rfl

/-- The first commit wins: no later event replaces the marker. -/
theorem marker_stable {a : Nat} (e : Event) (hm : s.marker = some a) :
    (e.step c gen s).marker = some a := by
  unfold Event.step Event.apply
  split
  · exact hm
  · cases e with
    | fetch b t =>
      simp only
      split
      · exact hm
      · split
        · exact hm
        · split
          · exact hm
          · split
            · exact hm
            · exact hm
    | commit b =>
      simp only
      split
      · split
        · split
          · next hn => rw [hm] at hn; cases hn
          · exact hm
        · exact hm
      · exact hm
    | _ => exact hm

/-- The committed attempt produced every page, so its output is the task's whole output. -/
theorem committed_finished (h : Reachable c gen s) {a : Nat}
    (hm : s.marker = some a) : ∃ x, s.attempts[a]? = some x ∧ x.produced = c.pages :=
  h.inv.marker a hm

end Wvlet.Exchange
