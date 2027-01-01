/-
Licensed under the Apache License, Version 2.0.

Name resolution in the Typer:

- `findSymbol` is `Context.findSymbolByName`: the scope, then the visible top-level definitions, then
  (after an import of the bare name) a definition in any package.
- `identify` is `TyperRules.identifierRules`: a bare identifier denotes the symbol `findSymbol`
  returns, except that an input column shadows a function definition that is not completing, and a
  model argument. GenSQL rejects a model parameter named like a column of the input it is read
  over, so an argument beside a column is a parameter of a model that reads this one.
- `qualifier` is `TyperRules.identifierQualifierType`: what `x` in `x.name` denotes, where a relation
  of the input hides the definitions of its name.
- `resolveRelation` is `RelationRefResolver.resolveTableRef` behind the CTE and flow-stage names of
  `Typer.prepare`: what `from x` denotes.
- `resolveQualified` is its table tier for a qualified name (`from a.b`, `a.b.c`, `a.b.c.d`): a
  table declaration, the catalog that the first part names (a profile connector or a database
  imported on the in-process engine), or the active connector's catalog.
-/
import WvletFormal.NameLookup.Global

namespace Wvlet.NameLookup

/-- What a bare name is looked up in. -/
structure Env where
  scope : Scope
  units : List Unit
  /-- The package of the unit being typed. -/
  pkg : Pkg
  /-- Import references, as `Context.importDefs` lists them (newest first). -/
  imports : List Pkg

/-- A resolved symbol: a scope binding or a top-level definition. -/
inductive Binding where
  | local (x : Sym)
  | global (e : GEntry)
deriving Repr, DecidableEq

/-- The fixture spelling of a name. -/
def nameStr (n : Name) : String := "n" ++ toString n

/-- An `import` whose last segment is the name (`Import.importRef.leafName == name`). -/
def importsByName (imports : List Pkg) (n : Name) : Bool :=
  imports.any fun r => r.getLast? == some (nameStr n)

/--
`Context.findSymbolByName`, as the list of symbols it may return: empty when it returns `None`, a
single symbol for the scope and the visible definitions, and every candidate of `findFirstAnywhere`
for the import fallback (it picks one of them in hash-map order).
-/
def findSymbol (env : Env) (n : Name) : List Binding :=
  match env.scope.lookup n with
  | some x => [.local x]
  | none =>
    match visibleEntries env.units n env.pkg env.imports with
    | w :: _ => [.global w]
    | [] =>
      if importsByName env.imports n then (anywhereCandidates env.units n).map .global else []

/-- A local binding wins over every global definition and import. -/
theorem findSymbol_local (env : Env) (n : Name) (x : Sym) (h : env.scope.lookup n = some x) :
    findSymbol env n = [.local x] := by
  simp [findSymbol, h]

/--
Re-running lookup after a new local binding (the multi-pass comment in `identifierRules`): the next
lookup returns the new binding, whatever the global index and the imports hold.
-/
theorem findSymbol_add (env : Env) (n : Name) (x : Sym) :
    findSymbol { env with scope := env.scope.add n x } n = [.local x] :=
  findSymbol_local _ _ _ (Scope.lookup_add_self _ _ _)

/-- A new local binding changes the lookup of no other name. -/
theorem findSymbol_add_ne (env : Env) {n m : Name} (x : Sym) (h : m ≠ n) :
    findSymbol { env with scope := env.scope.add n x } m = findSymbol env m := by
  simp [findSymbol, Scope.lookup_add_ne _ _ h]

/-- Without a local binding, the visible definition with the strictly smallest rank wins. -/
theorem findSymbol_global (env : Env) (n : Name) (w : GEntry) (hs : env.scope.lookup n = none)
    (hw : w ∈ entriesIn env.units n (visiblePackages env.pkg env.imports))
    (hmin : ∀ e ∈ entriesIn env.units n (visiblePackages env.pkg env.imports), e ≠ w →
      w.rank < e.rank) :
    findSymbol env n = [.global w] := by
  have hh := visibleEntries_unique_min env.units n env.pkg env.imports w hw hmin
  unfold findSymbol; rw [hs]; simp only
  cases h : visibleEntries env.units n env.pkg env.imports with
  | nil => simp [h] at hh
  | cons v vs => simp [h] at hh; simp [hh]

/--
The import fallback is the last tier: it applies only when no local binding and no visible
definition exists, and only after an import of the bare name.
-/
theorem findSymbol_anywhere (env : Env) (n : Name) (b : Binding) (hb : b ∈ findSymbol env n)
    (hs : env.scope.lookup n = none) (hv : visibleEntries env.units n env.pkg env.imports = []) :
    importsByName env.imports n = true ∧ ∃ e ∈ anywhereCandidates env.units n, b = .global e := by
  unfold findSymbol at hb; rw [hs, hv] at hb; simp only at hb
  split at hb
  · rename_i hi
    simp only [List.mem_map] at hb
    obtain ⟨e, he, rfl⟩ := hb
    exact ⟨hi, e, he, rfl⟩
  · simp at hb

/-! ## Bare identifiers -/

/-- The kinds of term symbols the lookup distinguishes. -/
inductive Kind where
  | function   -- MethodSymbolInfo
  | value      -- ValSymbolInfo of a value that isn't a definition, such as a lambda's parameter
  | constant   -- ValSymbolInfo of a `val x = ...` of a non-relation value
  | argument   -- ValSymbolInfo of a model argument that isn't a relation, bound by GenSQL
  | tableValue -- ValSymbolInfo of a table value constant (`val t(a, b) = [[...]]`)
  | model      -- ModelSymbolInfo
  | alias      -- RelationAliasSymbolInfo (`... as name`)
  | other      -- any other term symbol, e.g. SavedRelationSymbolInfo
deriving Repr, DecidableEq

/-- A symbol's kind, and whether its lazy completion is running. -/
structure Info where
  kind : Kind
  completing : Bool
deriving Repr, DecidableEq

/-- `isFunctionDef` in `identifierRules`. -/
def Info.isLiveFunction (i : Info) : Bool := i.kind == .function && !i.completing

/--
`isModelArgument` in `identifierRules`. GenSQL puts the arguments in place of the names in a model's
body before the body is typed again, so a name left there isn't one of them.
-/
def Info.isArgument (i : Info) : Bool := i.kind == .argument && !i.completing

/--
A symbol whose tree is a `ValDef` in `identifierRules`, also while its completion is running.
-/
def Info.isConstant (i : Info) : Bool := i.kind == .constant || i.kind == .tableValue

/--
What else a bare name may denote: a column of the input relation, or else a parameter of the model
whose body reads it.
-/
inductive Column where
  | none
  | untyped -- a column whose type isn't resolved
  | typed
  | parameter -- a parameter of the enclosing model
deriving Repr, DecidableEq

/-- The symbols that the column shadows. -/
def Column.shadows (c : Column) (i : Info) : Bool :=
  match c with
  | .none => false
  | .untyped => i.isLiveFunction || i.isArgument
  | .typed => i.isLiveFunction || i.isArgument
  | .parameter => i.isLiveFunction || i.isArgument || i.isConstant

inductive IdentResult (α : Type) where
  | column
  | symbol (b : α)
  | unresolved
deriving Repr, DecidableEq

/-- `identifierRules` for an `Identifier`, given what `findSymbolByName` returned. -/
def identify {α : Type} (found : Option α) (info : α → Info) (column : Column) : IdentResult α :=
  match found with
  | some b => if column.shadows (info b) then .column else .symbol b
  | none => if column = .none then .unresolved else .column

/--
The precedence of a bare identifier: the column wins exactly when the input relation has it and
the lookup found nothing, a function definition that is not completing, or a model argument. A model's
parameter also wins over a `val`.
-/
theorem identify_column_iff {α : Type} (found : Option α) (info : α → Info) (column : Column) :
    identify found info column = .column ↔
      column ≠ .none ∧ ∀ b, found = some b →
        (info b).isLiveFunction = true ∨ (info b).isArgument = true ∨
          (column = .parameter ∧ (info b).isConstant = true) := by
  cases found with
  | none => cases column <;> simp [identify]
  | some b =>
    simp only [identify]
    cases column <;> cases hf : (info b).isLiveFunction <;> cases ha : (info b).isArgument <;>
      cases hc : (info b).isConstant <;> simp [Column.shadows, hf, ha, hc]

/-- Any other symbol the lookup finds wins over a same-named column or parameter. -/
theorem identify_symbol {α : Type} (b : α) (info : α → Info) (column : Column)
    (h : (info b).isLiveFunction = false) (ha : (info b).isArgument = false)
    (hc : (info b).isConstant = false) :
    identify (some b) info column = .symbol b := by
  cases column <;> simp [identify, Column.shadows, h, ha, hc]

/-- A `val` wins over a column of the input, whose type it replaces. -/
theorem identify_constant_column {α : Type} (b : α) (info : α → Info)
    (h : (info b).kind = .constant) : identify (some b) info .typed = .symbol b := by
  simp [identify, Column.shadows, Info.isLiveFunction, Info.isArgument, h]

/-- In the body of a model, a parameter hides a `val` of the same name. -/
theorem identify_constant_parameter {α : Type} (b : α) (info : α → Info)
    (h : (info b).isConstant = true) : identify (some b) info .parameter = .column := by
  simp [identify, Column.shadows, h]

/--
A model argument decides what a name denotes only when the input has no column of that name: the
type of a column doesn't depend on the name of a parameter of a model that reads it.
-/
theorem identify_argument_column {α : Type} (b : α) (info : α → Info)
    (h : (info b).isArgument = true) : identify (some b) info .typed = .column := by
  simp [identify, Column.shadows, h]

/-- So does a column of unknown type: a caller's parameter doesn't give it a type. -/
theorem identify_argument_untyped {α : Type} (b : α) (info : α → Info)
    (h : (info b).isArgument = true) : identify (some b) info .untyped = .column := by
  simp [identify, Column.shadows, h]

/-- An identifier is unresolved exactly when the lookup and the input relation both miss. -/
theorem identify_unresolved_iff {α : Type} (found : Option α) (info : α → Info) (column : Column) :
    identify found info column = .unresolved ↔ found = none ∧ column = .none := by
  cases found with
  | none => cases column <;> simp [identify]
  | some b => simp only [identify]; split <;> simp

/--
Multi-pass consistency for identifiers: after a pass adds a local binding `x`, the identifier
denotes `x`, unless a same-named column shadows `x`.
-/
theorem identify_after_add (env : Env) (n : Name) (x : Sym) (info : Binding → Info)
    (column : Column) :
    identify (findSymbol { env with scope := env.scope.add n x } n).head? info column =
      if column.shadows (info (.local x)) then .column else .symbol (.local x) := by
  rw [findSymbol_add]; rfl

/--
Lambda parameters (`Typer.typeLambda`): the Typer binds each parameter of `xs.transform(x -> ...)`
as a value with `add` in a child scope of the enclosing expression, so inside the lambda body the
parameter wins over a same-named input column, an outer local binding, and every top-level
definition or import, and a parameter of the enclosing model.
-/
theorem identify_lambda_param (env : Env) (n : Name) (x : Sym) (info : Binding → Info)
    (column : Column) (hv : (info (.local x)).kind = .value) :
    identify (findSymbol { env with scope := env.scope.child.add n x } n).head? info column =
      .symbol (.local x) := by
  have h : findSymbol { env with scope := env.scope.child.add n x } n = [.local x] :=
    findSymbol_local _ _ _ (Scope.lookup_add_self _ _ _)
  rw [h]
  cases column <;>
    simp [identify, Column.shadows, Info.isLiveFunction, Info.isArgument, Info.isConstant, hv]

/-! ## Relation names -/

inductive RelResult where
  | localRelation -- a CTE alias or flow stage of the enclosing query
  | keep          -- left unresolved: a recursive reference, or a plain value
  | modelScan
  | values        -- a table value constant
  | aliasRelation -- the aliased query
  | table         -- a table declaration or the catalog
deriving Repr, DecidableEq

/-- `from x`: the local relation names, then `findSymbolByName`, then tables. -/
def resolveRelation (isLocal : Bool) (found : Option Info) : RelResult :=
  if isLocal then .localRelation else
  match found with
  | none => .table
  | some i =>
    if i.completing then .keep else
    match i.kind with
    | .model => .modelScan
    | .tableValue => .values
    | .value | .constant | .argument => .keep
    | .alias => .aliasRelation
    | .function | .other => .table

/-- Local relation names shadow every symbol and table. -/
theorem resolveRelation_local (found : Option Info) :
    resolveRelation true found = .localRelation := rfl

/--
Tables are the last tier: `from x` reaches a table only when no local relation and no relation
symbol has the name. A plain value or a completing symbol stops the lookup before the tables.
-/
theorem resolveRelation_table_iff (isLocal : Bool) (found : Option Info) :
    resolveRelation isLocal found = .table ↔
      isLocal = false ∧
        ∀ i, found = some i → i.completing = false ∧ (i.kind = .function ∨ i.kind = .other) := by
  cases isLocal with
  | true => simp [resolveRelation]
  | false =>
    cases found with
    | none => simp [resolveRelation]
    | some i =>
      simp only [resolveRelation]
      cases hc : i.completing <;> cases hk : i.kind <;> simp [hc, hk]

/-! ## Named results

`from a select ... select as a` reads the `a` from before the statement, and a text may define a
name several times. `RelationRefResolver.pickDefinition` chooses among the definitions of the
name in the text that has the reference, and those outside it.
-/

/-- Where a definition is, relative to the reference: it ends before it, has it inside, or follows. -/
inductive Place where
  | before
  | around
  | after
deriving Repr, DecidableEq

/-- A definition in the reference's own text. A named result isn't known before its query ends. -/
structure OwnDef where
  isResult : Bool
  place : Place
deriving Repr, DecidableEq

inductive Pick where
  | own (i : Nat)  -- the i-th definition of the text
  | outside        -- the first definition of another statement or file
  | none
deriving Repr, DecidableEq

/-- The index of the last definition that satisfies `p`. -/
def lastIdx (p : OwnDef → Bool) (own : List OwnDef) : Option Nat :=
  ((own.zipIdx.filter fun (d, _) => p d).getLast?).map (·.2)

/--
The last definition before the reference; else a model of the text, which may be written after its
use or read itself; else a definition outside; else a named result that follows. A result never
reads itself.
-/
def pickDefinition (own : List OwnDef) (outside : Bool) : Pick :=
  match lastIdx (·.place == .before) own with
  | some i => .own i
  | Option.none =>
    match lastIdx (!·.isResult) own with
    | some i => .own i
    | Option.none =>
      if outside then .outside else
      match lastIdx (·.place == .after) own with
      | some i => .own i
      | Option.none => .none

theorem lastIdx_sat (p : OwnDef → Bool) (own : List OwnDef) (i : Nat)
    (h : lastIdx p own = some i) : ∃ d, own[i]? = some d ∧ p d = true := by
  simp only [lastIdx, Option.map_eq_some_iff] at h
  obtain ⟨⟨d, j⟩, hl, rfl⟩ := h
  have hm := List.mem_of_getLast? hl
  simp only [List.mem_filter] at hm
  exact ⟨d, by simpa using List.mem_zipIdx_iff_getElem?.1 hm.1, hm.2⟩

/-- A named result never reads itself. -/
theorem pickDefinition_not_self (own : List OwnDef) (outside : Bool) (i : Nat)
    (h : pickDefinition own outside = .own i) :
    own[i]? ≠ some { isResult := true, place := .around } := by
  intro hc
  unfold pickDefinition at h
  split at h
  · rename_i j hj; cases h
    obtain ⟨d, hd, hp⟩ := lastIdx_sat _ _ _ hj
    rw [hc] at hd; cases hd; simp at hp
  · split at h
    · rename_i j hj; cases h
      obtain ⟨d, hd, hp⟩ := lastIdx_sat _ _ _ hj
      rw [hc] at hd; cases hd; simp at hp
    · split at h
      · cases h
      · split at h
        · rename_i j hj; cases h
          obtain ⟨d, hd, hp⟩ := lastIdx_sat _ _ _ hj
          rw [hc] at hd; cases hd; simp at hp
        · cases h

/-- `from a ... select as a` alone in its text reads the definition from before it. -/
theorem pickDefinition_self_reads_outside :
    pickDefinition [{ isResult := true, place := .around }] true = .outside := by decide

/--
`RelationRefResolver.isParameter`: in the body of a model with a parameter `x` of type `any`,
`from x` reads the parameter, so a definition of the name is not found. Once the model expands, the
name has the argument.
-/
def relationSymbol (isParameter : Bool) (found : Option Info) : Option Info :=
  if isParameter then found.filter (·.isArgument) else found

/-- A definition never takes the place of a parameter, whatever the session defines. -/
theorem relationSymbol_parameter (found : Option Info) (h : ∀ i, found = some i → i.isArgument = false) :
    resolveRelation false (relationSymbol true found) = .table := by
  cases found with
  | none => rfl
  | some i =>
    have hi := h i rfl
    simp [relationSymbol, Option.filter, hi, resolveRelation]

/-! ## Qualifiers of columns -/

/--
A name that stays what it is beside a relation: one that the query binds, such as a lambda's
parameter, an argument of a model, or a `val` of a plain value, which GenSQL puts in place of its
name.
-/
def Info.isBound (i : Info) : Bool :=
  (i.kind == .value || i.kind == .argument || i.kind == .constant) && !i.completing

/-- What `x` in `x.name` denotes in an expression. -/
inductive QualifierResult (α : Type) where
  | relation -- the relation of the input with that name
  | column
  | symbol (b : α)
  | unresolved
deriving Repr, DecidableEq

/--
`identifierQualifierType`: `related` says that a relation of the input has the name. It takes the
place of a definition and of a name that isn't resolved.
-/
def qualifier {α : Type} (found : Option α) (info : α → Info) (column : Column) (related : Bool) :
    QualifierResult α :=
  match identify found info column with
  | .column => .column
  | .symbol b => if related && !(info b).isBound then .relation else .symbol b
  | .unresolved => if related then .relation else .unresolved

/-- Without a relation of that name, the qualifier is what the bare name is. -/
theorem qualifier_unrelated {α : Type} (found : Option α) (info : α → Info) (column : Column) :
    qualifier found info column false =
      match identify found info column with
      | .column => .column
      | .symbol b => .symbol b
      | .unresolved => .unresolved := by
  unfold qualifier; cases identify found info column <;> simp

/--
A definition elsewhere never changes what the qualifier denotes: with a relation of that name and no
column, adding a model, a table value, or a function of the name leaves it the relation.
-/
theorem qualifier_definition {α : Type} (found : Option α) (info : α → Info)
    (h : ∀ b, found = some b → (info b).isBound = false) :
    qualifier found info .none true = .relation := by
  cases found with
  | none => simp [qualifier, identify]
  | some b => simp [qualifier, identify, Column.shadows, h b rfl]

/-! ## Qualified table names

The first part of a qualified table name names at most one catalog of the session: a profile
connector, or a database imported on the in-process engine. The runner rejects an import alias that
names a connector (`BasePlanExecutor.checkDatabaseAlias`) or another imported database
(`WvletEngineSession.checkAlias`), so `Head` is a function of the name. Which connector is active
decides only `inActive`, the default catalog's answer.
-/

/-- What the first part of a qualified table name names. -/
inductive Head where
  | connector -- a profile connector (`ConnectorCatalogEntry` with a connector site)
  | imported  -- a database imported on the in-process engine (the `engine` site)
  | none      -- neither: a catalog or schema of the active connector
deriving Repr, DecidableEq

/-- What a qualified name finds. -/
structure TableEnv where
  head : Head
  /-- A table declaration (`table t in c.s`) is bound to the name's qualifier. -/
  declared : Bool
  /-- The catalog that the first part names has the table. -/
  inHead : Bool
  /-- The active connector's catalog (the default catalog) has the table. -/
  inActive : Bool
deriving Repr, DecidableEq

inductive TableResult where
  | declared   -- the bound table declaration
  | connector  -- the named connector's table
  | engine     -- the imported database's table, which the in-process engine reads
  | active     -- the active connector's table
  | unresolved
deriving Repr, DecidableEq

/--
`resolveTableRef` after symbol lookup left the name to the tables: a declaration bound to the
qualifier unless the first part names a catalog, then that catalog, then the default catalog.
-/
def resolveQualified (e : TableEnv) : TableResult :=
  match e.head with
  | .none => if e.declared then .declared else if e.inActive then .active else .unresolved
  | .connector => if e.inHead then .connector else if e.inActive then .active else .unresolved
  | .imported => if e.inHead then .engine else if e.inActive then .active else .unresolved

/--
An imported database's table resolves to the engine whatever connector is active: neither the
active connector's tables nor a table declaration of the same location shadow it.
-/
theorem resolveQualified_imported (declared inActive : Bool) :
    resolveQualified { head := .imported, declared, inHead := true, inActive } = .engine := rfl

/-- A connector's table resolves to that connector whatever connector is active. -/
theorem resolveQualified_connector (declared inActive : Bool) :
    resolveQualified { head := .connector, declared, inHead := true, inActive } = .connector := rfl

/-- Only a name whose first part is an imported database reaches the engine's tables. -/
theorem resolveQualified_engine_iff (e : TableEnv) :
    resolveQualified e = .engine ↔ e.head = .imported ∧ e.inHead = true := by
  rcases e with ⟨head, declared, inHead, inActive⟩
  cases head <;> cases declared <;> cases inHead <;> cases inActive <;> simp [resolveQualified]

/-- A table declaration binds only names whose first part names no catalog of the session. -/
theorem resolveQualified_declared_iff (e : TableEnv) :
    resolveQualified e = .declared ↔ e.head = .none ∧ e.declared = true := by
  rcases e with ⟨head, declared, inHead, inActive⟩
  cases head <;> cases declared <;> cases inHead <;> cases inActive <;> simp [resolveQualified]

/--
Imports add names without moving others: with the first part naming no import, the result is the
one of a session without imports, so a name that resolved before an import resolves the same after.
-/
theorem resolveQualified_import_conservative (e : TableEnv) (h : e.head ≠ .imported) :
    resolveQualified e ≠ .engine := by
  intro he
  exact h ((resolveQualified_engine_iff e).mp he).1

end Wvlet.NameLookup
