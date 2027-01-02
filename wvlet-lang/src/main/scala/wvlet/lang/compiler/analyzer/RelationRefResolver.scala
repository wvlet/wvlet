/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.compiler.analyzer

import wvlet.lang.api.Span
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.Catalog
import wvlet.lang.compiler.CatalogSite
import wvlet.lang.compiler.ConnectorCatalogEntry
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.ContextLogSupport
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.ModelSymbolInfo
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.RelationAliasSymbolInfo
import wvlet.lang.compiler.SourceLocator
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.ValSymbolInfo
import wvlet.lang.compiler.analyzer.duckdb.DuckDB
import wvlet.lang.compiler.typer.ArgumentTypeCheck
import wvlet.lang.compiler.typer.TableShapeDeclaredAsType
import wvlet.lang.compiler.typer.TyperRules
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.EmptyRelationType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.DataType.UnresolvedRelationType
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * Resolution of table, model, and data-file references into concrete scan nodes. Compilation of
  * `.wv`/`.sql` file imports stays in the Typer because it requires re-running the phase on the
  * referenced unit.
  */
object RelationRefResolver extends ContextLogSupport:

  private def lookupType(name: Name, context: Context): Option[Symbol] = context.findSymbolByName(
    name
  )

  private def lookup(qName: NameExpr, context: Context): Option[Symbol] =
    qName match
      case i: Identifier =>
        lookupType(i.toTermName, context)
      case d: DotRef =>
        // Qualified names resolve through schema-bound table types (resolveTableType),
        // connector-qualified references, or the default catalog
        None
      case _ =>
        None

  /** Where a definition is, relative to a reference in the same text */
  private[compiler] enum Place:
    case Before,
      Around,
      After

  /** A definition in the text of the reference. A result is one named with `select as` */
  private[compiler] case class OwnDefinition[A](isResult: Boolean, place: Place, value: A)

  /**
    * The definition that `from <name>` reads: the last one before it in its text, else a model of
    * the text, else one from outside the text, else a result that follows. `from a select ...
    * select as a` reads the `a` from before it, as a result isn't known until its query ends
    */
  private[compiler] def pickDefinition[A](
      own: List[OwnDefinition[A]],
      outside: Option[A]
  ): Option[A] =
    def last(p: OwnDefinition[A] => Boolean): Option[A] = own.findLast(p).map(_.value)
    last(_.place == Place.Before)
      .orElse(last(!_.isResult))
      .orElse(outside)
      .orElse(last(_.place == Place.After))

  /**
    * Whether the reference is to a parameter of the enclosing model, not to a definition of the
    * name. While the model expands, the scope has the argument, and the reference is what it names
    */
  private def isParameter(ref: NameExpr)(using context: Context): Boolean =
    val name = Name.termName(ref.leafName)
    TyperRules.enclosingParameterType(name).contains(DataType.UnknownType) &&
    !context.outersIterator.exists(c => isArgument(c.scope.lookupSymbol(name)))

  private def isArgument(symbol: Option[Symbol]): Boolean = symbol
    .filterNot(_.isCompleting)
    .map(_.symbolInfo)
    .exists {
      case v: ValSymbolInfo =>
        v.isModelArgument
      case _ =>
        false
    }

  private def textSpanOf(definition: Symbol): Span =
    // The info of a definition whose completion is running can't be read
    if definition.isCompleting then
      definition.span
    else
      definition.symbolInfo match
        case a: RelationAliasSymbolInfo =>
          a.querySpan
        case _ =>
          definition.span

  /** The definition that `from <name>` at `span` reads, if it isn't a table of a catalog */
  private[compiler] def lookupRelation(
      name: NameExpr,
      span: Span,
      context: Context
  ): Option[Symbol] =
    val found = lookup(name, context).filterNot(_ => isParameter(name)(using context))
    found match
      case Some(sym) =>
        val visible       = context.visibleDefinitions(sym.name)
        val (own, others) = visible.partition(_.unit eq context.compilationUnit)
        // A name bound in the scope alone, such as a model's parameter, comes first. Without a named
        // result, a definition in the text does
        if !own.exists(_.symbol.isRelationAlias) || !visible.exists(_.symbol eq sym) ||
          visible.headOption.exists(context.isLater)
        then
          found
        else
          val definitions = own
            .map(_.symbol)
            .distinct
            .map(s => (s, textSpanOf(s)))
            .sortBy(_._2.start)
            .map { (s, definedAt) =>
              val place =
                if definedAt.end <= span.start then
                  Place.Before
                else if definedAt.start >= span.end then
                  Place.After
                else
                  Place.Around
              OwnDefinition(s.isRelationAlias, place, s)
            }
          pickDefinition(definitions, others.headOption.map(_.symbol))
      case None =>
        None
    end match
  end lookupRelation

  private def resolveAsTable(ref: TableRef)(using context: Context): Relation = resolveTableType(
    ref,
    context
  ).orElse(resolveConnectorQualifiedRef(ref, context))
    .getOrElse(resolveFromDefaultCatalog(ref, context))

  /** The table that a write to `ref` changes, which is never a model or a local relation */
  def resolveStoredTable(ref: TableRef)(using context: Context): Option[Relation] = Some(
    resolveAsTable(ref)
  ).filter(_.relationType.isResolved)

  /**
    * Resolve a TableRef into a ModelScan, Values (table value constant), aliased relation, or
    * TableScan using the symbols in scope and the catalog
    */
  def resolveTableRef(ref: TableRef)(using context: Context): Relation =
    ref.pin match
      case Some(pin) =>
        // A pinned read names a stored table at a version, never a model or a local relation
        resolveAt(ref, pin, context)
      case None =>
        resolveUnpinned(ref, resolveAsTable(ref))

  // `changes(t, ...)` has the change columns after the table's
  private def withChanges(pin: TablePin)(tbl: Catalog.TableDef): Catalog.TableDef =
    pin match
      case _: TablePin.Changes =>
        tbl.copy(columns =
          tbl.columns ++ TablePin.changeColumns.map((n, t) => Catalog.TableColumn(n, t))
        )
      case _ =>
        tbl

  private def resolveAt(ref: TableRef, pin: TablePin, context: Context): Relation =
    if nameParts(ref.name).length > 3 then
      ref
    else
      val tableName = AccessCheck.tableNameOf(ref.name)
      context.catalog.findTableAt(tableName, context.defaultSchema, pin).map(withChanges(pin)) match
        case Some(tbl) =>
          // A catalog may name the version's table on its own (e.g. `t@120`); the reference keeps
          // its name for column qualifiers
          val scan = TableScan(
            tableName.copy(name = tbl.name),
            tbl.schemaType,
            tbl.schemaType.fields,
            ref.span,
            pin = Some(pin)
          )
          if tbl.name == tableName.name then
            scan
          else
            AliasedRelation(scan, NameExpr.fromString(tableName.name, ref.span), None, ref.span)
        case None =>
          ref

  private def resolveUnpinned(ref: TableRef, resolveAsTable: => Relation)(using
      context: Context
  ): Relation =
    lookupRelation(ref.name, ref.span, context) match
      case Some(sym) if sym.isCompleting =>
        // A reference to a definition whose lazy completion is in progress, i.e. a recursive
        // model reference. Leave it unresolved here so that model expansion can report the
        // recursion with the full reference path
        ref
      case Some(sym) =>
        // Reading symbolInfo forces the lazy completion of the definition (typing it in its
        // defining context), so cross-unit references resolve independently of unit order
        sym.symbolInfo match
          case mi: ModelSymbolInfo =>
            mi.dataType match
              case r: RelationType =>
                scanOf(
                  sym,
                  ModelScan(
                    TableName(ref.name.fullName),
                    Nil,
                    resolveNominalRelationType(r, context),
                    ref.span,
                    connector = modelConnector(sym)
                  )
                )
              case _ =>
                ref
          case v: ValSymbolInfo =>
            // Check if this is a table value constant by looking at the dataType
            v.dataType match
              case schemaType: DataType.SchemaType =>
                // Handle table value constants: val t1(id, val) = [[...]]
                // The expression is an ArrayConstructor containing rows (each row is also an
                // ArrayConstructor)
                v.expr match
                  case arr: ArrayConstructor =>
                    // arr.values contains the rows - use them directly. The declared schema
                    // (val t1(id, name) = ...) carries no column types, so refine them from
                    // the values of the rows
                    Values(arr.values, refineSchemaFromRows(schemaType, arr.values), arr.span)
                  case other =>
                    ref
              case _ =>
                // Regular val definition, not a table value constant
                ref
          case relAlias: RelationAliasSymbolInfo =>
            // Replace alias to the referenced query
            sym.tree match
              case r: Relation =>
                r
              case _ =>
                ref
          case _ =>
            // The name resolved to a term symbol that is not a relation definition, e.g. the
            // target of a `save to <table>` statement. Such a symbol carries no schema, so
            // resolve through the table declaration or the catalog instead; otherwise row and
            // trait methods of a declared table would not resolve on a direct scan (#2010)
            resolveAsTable
      case None =>
        resolveAsTable
    end match
  end resolveUnpinned

  /**
    * Expand a nominal relation type (e.g. a model's declared type annotation `model m: users`)
    * through the referenced type declaration, so a scan of the model carries the declared columns
    * and resolves them (and the declaration's row/trait methods) like a direct table scan (#2010)
    */
  private def resolveNominalRelationType(r: RelationType, context: Context): RelationType =
    r match
      case u: UnresolvedRelationType if u.typeName != Name.NoTypeName =>
        lookupType(u.typeName, context)
          .map(_.symbolInfo.dataType)
          .collectFirst { case tpe: SchemaType =>
            tpe
          }
          .getOrElse(r)
      case _ =>
        r

  /**
    * Resolve a table reference through a type definition, so table schemas described as source
    * (e.g. an imported static catalog, #1881) type-check without a live catalog connection. A plain
    * `type orders = {...}` matches only a bare `from orders` reference; a schema-bound
    * `type orders in <catalog>.<schema> = {...}` also matches schema/catalog-qualified references
    * and compiles to a scan of the bound location
    */
  private def resolveTableType(ref: TableRef, context: Context): Option[Relation] =
    nameParts(ref.name) match
      case Nil =>
        None
      case parts if parts.init.headOption.flatMap(context.connectorCatalog).isDefined =>
        // Connector names shadow catalog/schema names, and connector-qualified scans carry
        // routing metadata (connectorName) that bound types must not drop; leave the
        // reference to resolveConnectorQualifiedRef
        None
      case parts =>
        val qualifier = parts.init
        val leaf      = parts.last
        lookupType(Name.typeName(leaf), context).flatMap { sym =>
          sym.symbolInfo.dataType match
            case tpe: SchemaType =>
              tableBindingOf(sym) match
                case Some(binding) if bindingMatches(qualifier, binding, context) =>
                  context.logTrace(s"Found a table type for ${leaf} bound to ${binding}")
                  warnTypeSpelledTableShape(sym, leaf, ref, context)
                  val tableName = TableName(Some(binding.catalog), Some(binding.schema), leaf)
                  Some(TableScan(tableName, tpe, tpe.fields, ref.span))
                case None if qualifier.isEmpty =>
                  context.logTrace(s"Found a table type for ${leaf}: ${tpe}")
                  warnTypeSpelledTableShape(sym, leaf, ref, context)
                  Some(TableScan(TableName(None, None, leaf), tpe, tpe.fields, ref.span))
                case _ =>
                  // The reference qualifier does not point to the type's bound location;
                  // leave it to connector/catalog resolution
                  None
            case _ =>
              None
        }

  /**
    * Deprecation warning when a table reference resolves through a relation-shaped `type`
    * definition (#1998): `table <name> [in <catalog>.<schema>] = {...}` is the canonical spelling
    * for stored-relation declarations. Method-only `type` definitions (interfaces) never trigger
    * this — only bodies that carry columns do
    */
  private def warnTypeSpelledTableShape(
      sym: Symbol,
      leaf: String,
      ref: TableRef,
      context: Context
  ): Unit =
    sym.tree match
      case t: TypeDef if !t.isTableDef && t.elems.exists(_.isInstanceOf[FieldDef]) =>
        context.addTyperError(
          TableShapeDeclaredAsType(leaf, t.tableBinding.map((c, s) => s"${c}.${s}"), ref.span)
        )
      case _ =>

  /**
    * The table location that a type is bound to via `type <name> in <catalog>.<schema>`.
    * Single-part contexts (e.g. `type string in duckdb`, or dialects extending them like
    * `td_trino`) keep their dialect-scope meaning and never bind tables
    */
  private case class TableBinding(catalog: String, schema: String):
    override def toString: String = s"${catalog}.${schema}"

  private def tableBindingOf(sym: Symbol): Option[TableBinding] =
    sym.tree match
      case t: TypeDef =>
        t.tableBinding.map((catalog, schema) => TableBinding(catalog, schema))
      case _ =>
        None

  private def bindingMatches(
      qualifier: List[String],
      binding: TableBinding,
      context: Context
  ): Boolean =
    TableBindings.qualifierMatches(qualifier, (binding.catalog, binding.schema))(using context)

  /**
    * Resolve `from <connector>.<table>`, `from <connector>.<schema>.<table>`, or `from
    * <connector>.<catalog>.<schema>.<table>` where the leading identifier names a connector
    * activated by the current profile, or a database imported on the in-process engine. Connector
    * names are checked only after symbol lookup (models, CTEs, aliases) has failed, and shadow
    * schema names of the default catalog. The 4-part form addresses engines spanning multiple
    * catalogs (e.g. Trino) and resolves through the connector entry's catalog provider.
    */
  private def resolveConnectorQualifiedRef(ref: TableRef, context: Context): Option[Relation] =
    // Decompose the DotRef structurally (not by splitting fullName) so quoted identifiers
    // containing dots keep their boundaries
    nameParts(ref.name) match
      case connectorName :: rest if rest.nonEmpty =>
        context
          .connectorCatalog(connectorName)
          .flatMap { entry =>
            val target =
              rest match
                case table :: Nil =>
                  Some((entry.catalog, entry.defaultSchema, table))
                case schema :: table :: Nil =>
                  Some((entry.catalog, schema, table))
                case catalog :: schema :: table :: Nil =>
                  // connector.catalog.schema.table (4-part, #1867)
                  entry.catalogFor(catalog).map(cat => (cat, schema, table))
                case _ =>
                  None
            target.flatMap { (catalog, schema, table) =>
              val tableName = TableName(Some(catalog.catalogName), Some(schema), table)
              Option
                .when(context.isActiveWvlet(connectorName))(savedTableKey(tableName)(using context))
                .flatMap(context.compilationUnit.savedTableTypes.get)
                .orElse(catalog.findTable(schema, table).map(_.schemaType))
                .map { tpe =>
                  TableScan(
                    tableName,
                    tpe,
                    tpe.fields,
                    ref.span,
                    connectorName = Option.when(entry.site == CatalogSite.Connector)(connectorName)
                  )
                }
            }
          }
      case _ =>
        None

  // The individual identifier parts of a qualified name, or Nil when the expression contains
  // anything other than a plain identifier chain
  private def nameParts(e: Expression): List[String] =
    e match
      case i: Identifier =>
        List(i.leafName)
      case DotRef(qualifier, name: Identifier, _, _) =>
        nameParts(qualifier) match
          case Nil =>
            Nil
          case parts =>
            parts :+ name.leafName
      case _ =>
        Nil

  private def resolveFromDefaultCatalog(ref: TableRef, context: Context): Relation =
    val parts = nameParts(ref.name)
    if parts.length > 3 ||
      parts.length > 1 && context.connectorCatalog(parts.head).exists(_.isHosted)
    then
      // A 4-part name resolves only through a connector (connector.catalog.schema.table); when
      // that fails, leave the reference unresolved instead of failing TableName.parse, so the
      // error reported downstream points at the reference itself. Nor is a table that its hosted
      // catalog doesn't show looked up elsewhere
      ref
    else
      val tableName = TableName.parse(ref.name.fullName)
      context
        .compilationUnit
        .savedTableTypes
        .get(savedTableKey(tableName)(using context))
        .orElse(context.catalog.findTable(tableName, context.defaultSchema).map(_.schemaType)) match
        case Some(schema) =>
          TableScan(tableName, schema, schema.fields, ref.span)
        case None =>
          context
            .workEnv
            .errorLogger
            .debug(s"Unresolved table ref: ${ref.name.fullName}: ${context.scope.getAllEntries}")
          ref
  end resolveFromDefaultCatalog

  /** The key of a table in [[CompilationUnit.savedTableTypes]] */
  def savedTableKey(t: TableName)(using context: Context): String =
    val (catalog, schema) =
      (t.catalog, t.schema) match
        case (Some(c), s) if context.isActiveWvlet(c) =>
          (None, s)
        case (None, Some(c)) if context.isActiveWvlet(c) =>
          (None, context.connectorCatalog(c).map(_.defaultSchema))
        case other =>
          other
    List(
      catalog.getOrElse(context.catalog.catalogName),
      schema.getOrElse(context.defaultSchema),
      t.name
    ).mkString(".").toLowerCase

  /** Remember the columns a statement saves to a table, for reads later in the unit */
  def recordSavedTable(stmt: LogicalPlan)(using context: Context): Unit =
    val saved = context.compilationUnit.savedTableTypes
    // An interpolated name (`<backquote interpolation>`) or a connector-qualified one isn't keyed
    def tableName(target: String): Option[TableName] =
      Option.when(!target.contains('<') && target.split('.').length <= 3)(TableName.parse(target))
    def forget(target: String): Unit = tableName(target).foreach { t =>
      context.compilationUnit.savedTableTypes = saved - savedTableKey(t)
    }
    def record(target: String, child: Relation): Unit =
      val fields = child.relationType.fields
      tableName(target) match
        case Some(t)
            if fields.nonEmpty &&
              fields.forall(f => f.name.name.nonEmpty && f.name.name != "*" && f.isResolved) =>
          context.compilationUnit.savedTableTypes =
            saved + (savedTableKey(t) -> SchemaType(None, Name.typeName(t.name), fields))
        case _ =>
          forget(target)
    stmt match
      case q: Query =>
        recordSavedTable(q.body)
      case s: SaveTo if s.isForTable && !s.ifNotExists =>
        record(s.targetName, s.child)
      case a: AppendTo if a.isForTable && a.columns.isEmpty =>
        tableName(a.targetName).foreach { t =>
          if !saved.contains(savedTableKey(t)) &&
            context.catalog.findTable(t, context.defaultSchema).isEmpty
          then
            record(a.targetName, a.child)
        }
      // Statements that replace, drop, or rename a table leave its type to the catalog
      case c: CreateTableAs if c.isForTable =>
        forget(c.targetName)
      case c: CreateTable =>
        forget(c.table.fullName)
      case d: DropTable =>
        forget(d.table.fullName)
      case a: AlterTable =>
        forget(a.table.fullName)
      case _ =>

  end recordSavedTable

  /**
    * Fill in unresolved column types of a table-value-constant schema from the values of its rows.
    * Also used by SymbolLabeler so that references through the val's symbol (e.g. alias-qualified
    * columns in joins) see the refined column types
    */
  def refineSchemaFromRows(schema: SchemaType, rows: List[Expression]): SchemaType =
    if schema.isResolved then
      schema
    else
      val types = Values.columnTypesOf(rows)
      if types.size != schema.columnTypes.size then
        schema
      else
        schema.copy(columnTypes =
          schema
            .columnTypes
            .zip(types)
            .map { (col, tpe) =>
              if col.dataType.isResolved then
                col
              else
                DataType.NamedType(col.name, tpe)
            }
        )

  /**
    * `show tables in <connector>[[.<catalog>].<schema>]` and `show schemas in
    * <connector>[.<catalog>]` as the names in the catalog of that connector, which the active
    * engine can't list. None for the names of the active catalog, and of a wvlet engine, whose
    * session lists them
    */
  def resolveConnectorShow(s: Show)(using context: Context): Option[Relation] =
    val parts                  = nameParts(s.inExpr)
    def isActive(name: String) = name.equalsIgnoreCase(context.catalog.catalogName)
    def connector: Option[ConnectorCatalogEntry] = context
      .connectorCatalog(parts.head)
      .filter(e => e.site == CatalogSite.Connector && e.catalog.dbType != DBType.Wvlet)
    def tables(c: Catalog, schema: String): Relation = AccessCheck.listing(
      s,
      c.listCurrentTableNames(schema)
        .filter(t => context.global.isAdmin || !AccessCheck.isStatementTable(t))
        .sorted
        .map(List(_))
    )
    // Under the name that queries use for the catalog
    def schemas(c: Catalog, name: String): Relation = AccessCheck.listing(
      s,
      c.listSchemaNames.sorted.map(List(name, _))
    )
    (s.showType, parts) match
      case (ShowType.tables, _ :: Nil) =>
        connector.map(e => tables(e.catalog, e.defaultSchema))
      case (ShowType.tables, c :: schema :: Nil) if !isActive(c) =>
        connector.map(e => tables(e.catalog, schema))
      case (ShowType.tables, _ :: catalog :: schema :: Nil) =>
        connector.flatMap(_.catalogFor(catalog)).map(tables(_, schema))
      case (ShowType.schemas, c :: Nil) if !isActive(c) =>
        connector.map(e => schemas(e.catalog, c))
      case (ShowType.schemas, _ :: catalog :: Nil) =>
        connector.flatMap(_.catalogFor(catalog)).map(schemas(_, catalog))
      case _ =>
        None

  end resolveConnectorShow

  /**
    * Resolve a table function call (e.g. a parameterized model reference) into a ModelScan
    */
  def resolveTableFunctionCall(ref: TableFunctionCall)(using context: Context): Relation =
    lookupRelation(ref.name, ref.span, context) match
      case Some(sym) if sym.isCompleting =>
        // A recursive parameterized-model reference; leave unresolved (see resolveTableRef)
        ref
      case Some(sym) =>
        val si = sym.symbolInfo
        si.tpe match
          case r: RelationType =>
            context.logTrace(s"Resolved model ref: ${ref.name.fullName} as ${r}")
            sym.tree match
              case md: ModelDef =>
                ArgumentTypeCheck.report(md.name.name, boundArgs(md.params, ref.args))
              case _ =>
            scanOf(
              sym,
              ModelScan(
                TableName(sym.name.name),
                ref.args,
                resolveNominalRelationType(r, context),
                ref.span,
                connector = modelConnector(sym)
              )
            )
          case _ =>
            ref
      case None =>
        context.logTrace(s"Unresolved model ref: ${ref.name.fullName}")
        ref

  private def boundArgs(params: List[DefArg], args: List[FunctionArg]): List[(DefArg, Expression)] =
    val names = params.map(_.name)
    args
      .map(_.bindTo(names))
      .zipWithIndex
      .flatMap { (arg, i) =>
        arg.name.fold(params.lift(i))(n => params.find(_.name == n)).map(_ -> arg.value)
      }

  // [[Context.findModelOf]] reads the symbol
  private def scanOf(model: Symbol, scan: ModelScan): ModelScan =
    scan.symbol = model
    scan

  /** The connector of `model <name> in <connector>` */
  private def modelConnector(sym: Symbol): Option[String] =
    sym.tree match
      case md: ModelDef =>
        md.connector.map(_.fullName)
      case _ =>
        None

  /**
    * Attach the model schema to an unresolved ModelScan
    */
  def resolveModelScan(m: ModelScan)(using context: Context): Relation =
    context.findTermSymbolByName(m.name.fullName) match
      case Some(sym) if !sym.isCompleting && sym.isModelDef =>
        // isModelDef forces the lazy completion, so sym.tree is the typed model definition
        sym.tree match
          case md: ModelDef =>
            val newModelScan = m.copy(
              schema = resolveNominalRelationType(md.relationType, context),
              connector = md.connector.map(_.fullName)
            )
            scanOf(sym, newModelScan)
          case _ =>
            m
      case _ =>
        m

  /**
    * Resolve a data-file reference (json/jsonl/parquet/csv/tsv, optionally gz/zst compressed, or a
    * local path whose schema the default catalog's engine knows) into a FileScan by analyzing the
    * file schema. References to `.wv`/`.sql` files are not handled here.
    */
  def resolveDataFileRef(f: FileRef)(using context: Context): Option[Relation] =
    def asWritten = scanOfCatalogFile(f.filePath, f.span)
    val resolved  =
      DataFilePath.parse(f.filePath) match
        case Some(dataFile) if isTableMetadata(f.filePath) =>
          asWritten.orElse(analyzeDataFile(f, dataFile))
        case Some(dataFile) if DataFilePath.isRemote(f.filePath) =>
          asWritten.orElse(analyzeDataFile(f, dataFile))
        case Some(dataFile) =>
          // The engine tells a Parquet file's columns without loading DuckDB. Asking another
          // connector's catalog would open that connector
          def fromEngine =
            if dataFile.format == DataFilePath.Format.PARQUET &&
              context.catalog.dbType == DBType.Wvlet
            then
              scanOfCatalogFile(context.dataFilePath(f.filePath), f.span)
            else
              None
          fromEngine.orElse(analyzeDataFile(f, dataFile)) match
            case Some(a) if a.schema == EmptyRelationType =>
              // A folder or a glob, which DuckDB's schemaOf doesn't describe. The engine will read
              // the analyzed path, which is resolved against the working folder
              scanOfCatalogFile(a.filePath, f.span).orElse(Some(a))
            case Some(a) if context.catalog.dbType == DBType.Wvlet && isCsv(dataFile) =>
              Some(withValuesOfEngine(a))
            case Some(a) =>
              Some(a)
            case None =>
              // No DuckDB on this platform
              asWritten
        case None =>
          // A folder, a glob, or an Iceberg table
          asWritten
    resolved.map(_.copy(written = Some(f.filePath)))

  end resolveDataFileRef

  private def isCsv(file: DataFilePath): Boolean =
    file.format == DataFilePath.Format.CSV || file.format == DataFilePath.Format.TSV

  /**
    * The scan of a CSV file that DuckDB typed, for the Wvlet engine. DuckDB keeps codes such as
    * `007` as text, while the engine reads them as numbers, so that `zip + 1` typed by DuckDB would
    * join texts
    */
  private def withValuesOfEngine(f: FileScan)(using context: Context): FileScan =
    val read =
      if f.columns.exists(_.dataType == DataType.StringType) then
        scanOfCatalogFile(f.filePath, f.span).map(_.columns).filter(_.size == f.columns.size)
      else
        None
    read match
      case Some(engineColumns) =>
        val columns = f
          .columns
          .zip(engineColumns)
          .map { (c, e) =>
            e.dataType match
              case DataType.LongType | DataType.DoubleType | DataType.BooleanType
                  if c.dataType == DataType.StringType && c.name == e.name =>
                e
              case _ =>
                c
          }
        f.schema match
          case s: DataType.SchemaType if columns != f.columns =>
            f.copy(schema = s.copy(columnTypes = columns), columns = columns)
          case _ =>
            f
      case None =>
        f

  // An Iceberg table's metadata, which is not a JSON data file
  private def isTableMetadata(path: String): Boolean = path.toLowerCase.endsWith(".metadata.json")

  /**
    * The path is kept as asked, so that the engine that told its schema also looks it up again. The
    * schema is not kept in the FileSchemaCache: it depends on the catalog, and the engine keeps
    * footers on its own. Compiling opens a remote path only for a host that runs what it compiles
    * (`typeRemoteFiles`); otherwise a catalog tells the schema only of a remote file that its host
    * already downloaded
    */
  private def scanOfCatalogFile(path: String, span: Span)(using
      context: Context
  ): Option[FileScan] = context
    .catalog
    .findFileSchema(path)
    .orElse(
      if DataFilePath.isRemote(path) && context.global.compilerOptions.typeRemoteFiles then
        context.catalog.findRemoteFileSchema(path)
      else
        None
    )
    .map(s => FileScan(SingleQuoteString(path, span), s, s.fields, span))

  private def analyzeDataFile(f: FileRef, dataFile: DataFilePath)(using
      context: Context
  ): Option[FileScan] =
    val file =
      if DuckDBAnalyzer.usesJsonAnalyzer(f.filePath, dataFile) then
        // JSONAnalyzer reads the file itself, so fail early with FILE_NOT_FOUND when missing
        Some(context.getDataFile(f.filePath, SourceLocator.locationOf(f)))
      else if DuckDB.isAvailable then
        Some(context.dataFilePath(f.filePath))
      else
        // No DuckDB on this platform (e.g. Scala.js without libduckdb)
        None
    file.map { path =>
      val relationType =
        if DataFilePath.isRemote(path) &&
          (!context.global.compilerOptions.typeRemoteFiles || RemoteAccess.needsIdentity(path))
        then
          // DuckDB may open the path, on a host that the author of the text chose, or with
          // credentials that aren't the user's
          EmptyRelationType
        else
          context
            .global
            .fileSchemaCache
            .getOrElseUpdate(path)(DuckDBAnalyzer.guessSchema(path, Some(dataFile)))
      FileScan(SingleQuoteString(path, f.span), relationType, relationType.fields, f.span)
    }

end RelationRefResolver
