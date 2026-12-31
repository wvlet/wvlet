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
package wvlet.lang.compiler.lsp

import wvlet.lang.api.Span
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.catalog.Catalog
import wvlet.lang.compiler.MethodSymbolInfo
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.analyzer.FunctionInliner
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.compiler.parser.WvletParser
import wvlet.lang.compiler.parser.WvletToken
import wvlet.lang.compiler.typer.BuiltinFunctions
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.SyntaxTreeNode
import wvlet.lang.model.plan.*

/**
  * A single completion candidate returned to an editor / language server client.
  *
  * @param label
  *   The text inserted when the item is selected (e.g. a keyword, model name, or column name)
  * @param kind
  *   The LSP `CompletionItemKind` numeric value (see [[CompletionItemKind]])
  * @param detail
  *   A short human-readable description shown next to the label (e.g. a data type or "model")
  */
case class CompletionItem(label: String, kind: Int, detail: String)

/**
  * LSP `CompletionItemKind` numeric values used by Wvlet completions. Only the subset relevant to
  * Wvlet is defined here. See the LSP specification for the full enumeration.
  */
object CompletionItemKind:
  val Field: Int    = 5
  val Variable: Int = 6
  val Class: Int    = 7
  val Module: Int   = 9
  val Function: Int = 3
  val Keyword: Int  = 14
  val Struct: Int   = 22

/**
  * Provides code completion candidates for the Wvlet language.
  *
  * The provider is deliberately platform independent (it lives in the cross-built `wvlet-lang`
  * module) so it can run on both the JVM and Scala.js, and be unit tested on the JVM. It never
  * throws for malformed or incomplete input: each completion tier is attempted independently and
  * degrades gracefully so that at least keyword candidates are always returned.
  *
  * The candidates are returned best first. Clients keep this order among the candidates that match
  * the typed text equally well. [[CompletionPosition]] decides it from the tokens before the
  * cursor.
  *
  * The candidates are produced in three tiers:
  *   1. Keywords — always available.
  *   1. In-file definitions (model / type / val / flow / partial-query names) — extracted with a
  *      parse-only pass that skips statements with a syntax error.
  *   1. Column names of the query relation enclosing the cursor — extracted after best-effort full
  *      typing.
  */
object CompletionProvider:

  /**
    * Keyword candidates. These are always available regardless of the cursor position. Soft
    * statement heads (`table`, `trait`, `reshape`, #1999) are identifier tokens to the scanner, so
    * they are appended explicitly — WvletToken.keywords cannot see them
    */
  def keywordItems: List[CompletionItem] =
    val hardKeywords =
      WvletToken
        .keywords
        .map(k => CompletionItem(k.str, CompletionItemKind.Keyword, "keyword"))
        .toList
    val softKeywords = (WvletParser.statementHeadSoftKeywords + WvletParser.applyKeyword)
      .toList
      .sorted
      .map(k => CompletionItem(k, CompletionItemKind.Keyword, "keyword"))
    hardKeywords ++ softKeywords

  /**
    * Find the innermost syntax tree node whose span contains the given character offset.
    *
    * The innermost node is the one with the smallest containing span. Returns None if no node
    * covers the offset (e.g. the offset points into trailing whitespace of an incomplete input).
    *
    * @param plan
    *   The (unresolved or resolved) plan to search
    * @param offset
    *   0-based character offset into the source
    */
  def nodeAt(plan: LogicalPlan, offset: Int): Option[SyntaxTreeNode] =
    plan.collectAllNodes.filter(_.span.containsInclusive(offset)).sortBy(_.span.size).headOption

  /**
    * Extract completion items for the definitions (models, types, vals, flows, ...) declared at the
    * top level of the given plan.
    *
    * This intentionally recurses only into `PackageDef` containers instead of walking the whole
    * tree with `collectAllNodes`: definitions nested inside model/type bodies are not referenceable
    * from other top-level statements, so surfacing them would only add noise (and a full-tree walk
    * would also visit every expression node of the parse-only plan).
    */
  def definitionItems(plan: LogicalPlan, cursor: Option[Int] = None): List[CompletionItem] =
    val buf                        = List.newBuilder[CompletionItem]
    def loop(p: LogicalPlan): Unit =
      p match
        case pkg: PackageDef =>
          pkg.statements.foreach(loop)
        case d @ (_: ModelDef | _: ValDef) if cursor.exists(d.span.containsInclusive) =>
        case m: ModelDef                                                              =>
          buf += CompletionItem(m.name.fullName, CompletionItemKind.Class, "model")
        case t: TypeDef =>
          val detail =
            if t.tableBinding.nonEmpty then
              "table"
            else
              "type"
          buf += CompletionItem(t.name.name, CompletionItemKind.Struct, detail)
        case f: TopLevelFunctionDef =>
          buf +=
            CompletionItem(
              f.functionDef.name.name,
              CompletionItemKind.Function,
              functionDetail(f.functionDef)
            )
        case v: ValDef =>
          buf += CompletionItem(v.name.name, CompletionItemKind.Variable, "val")
        case p: PartialQueryDef =>
          buf += CompletionItem(p.name.name, CompletionItemKind.Function, "query")
        case fl: FlowDef =>
          buf += CompletionItem(fl.name.name, CompletionItemKind.Function, "flow")
        case _ =>
    loop(plan)
    buf.result()

  end definitionItems

  /**
    * Extract completion items for the names bound by the for-loops enclosing the offset: each loop
    * variable and the definitions declared in its body. Unlike [[definitionItems]], these are
    * visible only inside the loop, so they are collected for the current document only
    */
  def loopScopeItems(plan: LogicalPlan, offset: Int): List[CompletionItem] =
    val buf                        = List.newBuilder[CompletionItem]
    def loop(p: LogicalPlan): Unit =
      p match
        case pkg: PackageDef =>
          pkg.statements.foreach(loop)
        case f: ForLoop if f.span.containsInclusive(offset) =>
          buf += CompletionItem(f.variable.name, CompletionItemKind.Variable, "loop variable")
          f.body.foreach(stmt => buf ++= definitionItems(stmt, Some(offset)))
          f.body.foreach(loop)
        case _ =>
    loop(plan)
    buf.result()

  /**
    * The completion detail of a function definition, rendered as its signature `(args): ret` (e.g.
    * `(a1: string, a2: string): string`) so the suggestion shows how to call the function. Falls
    * back to the plain `function` label when the def declares neither arguments nor a return type
    */
  private def functionDetail(f: FunctionDef): String =
    val args =
      if f.args.isEmpty then
        ""
      else
        f.args.map(a => s"${a.name.name}: ${a.dataType.wvExpr}").mkString("(", ", ", ")")
    val ret = f.retType.map(t => s": ${t.wvExpr}").getOrElse("")
    if args.isEmpty && ret.isEmpty then
      "function"
    else
      s"${args}${ret}"

  /**
    * Extract column completion items visible at the given cursor offset. The columns come from the
    * input and output schema of the query relation that most tightly encloses the cursor; when no
    * relation encloses the cursor (e.g. a trailing space or newline at the end of the file), the
    * relation nearest to the cursor is used as a fallback so that suggestions come from the query
    * being edited rather than an unrelated definition elsewhere in the file.
    */
  def columnItems(plan: LogicalPlan, offset: Int, from: Int = 0): List[CompletionItem] =
    enclosingRelation(plan, offset, from) match
      case None =>
        Nil
      case Some(enclosing) =>
        val fields =
          try
            enclosing.inputRelationType.fields ++ enclosing.relationType.fields
          catch
            case e: Throwable =>
              IgnoredErrors.ignore(e)
              Nil
        fields
          // A placeholder in parentheses has the name `<empty>`
          .filter(f => !f.name.isEmpty && !f.name.name.startsWith("<"))
          .map(f => CompletionItem(f.name.name, CompletionItemKind.Field, f.dataType.typeName.name))
          .distinct

  /**
    * The query relation that most tightly encloses the cursor, falling back to the relation nearest
    * to the cursor when none contains it (e.g. a trailing space or newline at the end of the file)
    */
  private def enclosingRelation(plan: LogicalPlan, offset: Int, from: Int = 0): Option[Relation] =
    val relations = plan
      .collectAllNodes
      .collect {
        case r: Relation if r.span.exists && r.span.start >= from =>
          r
      }
    if relations.isEmpty then
      None
    else
      relations
        .filter(_.span.containsInclusive(offset))
        .sortBy(_.span.size)
        .headOption
        .orElse {
          // Nearest relation by span distance to the cursor
          Some(
            relations.minBy { r =>
              if offset < r.span.start then
                r.span.start - offset
              else if offset > r.span.end then
                offset - r.span.end
              else
                0
            }
          )
        }

  /**
    * Compute completion candidates for the given source at the given character offset.
    *
    * This is the main entry point. It never throws: parsing and typing are attempted defensively so
    * that partially written queries (e.g. a trailing `from ` or `select foo.`) still yield useful
    * results.
    *
    * @param content
    *   The full Wvlet source text
    * @param offset
    *   0-based character offset of the cursor
    * @param compiler
    *   A compiler used for the best-effort full typing pass that resolves column names
    * @param from
    *   Start of the text being edited in `content`, when definitions it can use come before it. The
    *   columns of queries in those definitions are not offered
    */
  def complete(
      content: String,
      offset: Int,
      compiler: Compiler,
      from: Int = 0
  ): List[CompletionItem] =
    // A member-access context (`alias.`, `schema.`, `name.upper.`, `1.`) returns only the members
    // of the qualifier, so typing `.` does not pop the full keyword list
    memberDotAt(content, offset) match
      case Some(dotOffset) =>
        val receiver =
          try
            MemberReceiver.at(content, dotOffset)
          catch
            case e: Throwable =>
              IgnoredErrors.ignore(e)
              None
        val qualified = dotContextAt(content, offset)
        // A name may refer to a relation, a schema, or `_`, which are not values
        def nameItems(dotCtx: DotContext): List[CompletionItem] =
          val items = memberItems(content, offset, dotCtx, compiler)
          receiver match
            case Some(r) if items.isEmpty =>
              // The text around the cursor may not parse; retry without it
              val query = s"${r.queryWith(r.expr)}."
              memberItems(
                query,
                query.length,
                dotCtx.copy(
                  dotOffset = query.length - 1,
                  prefix = "",
                  start = query.length - 1 - (dotCtx.dotOffset - dotCtx.start)
                ),
                compiler
              )
            case _ =>
              items
        def valueItems: List[CompletionItem] = receiver
          .map(receiverMemberItems(_, compiler))
          .getOrElse(Nil)
        qualified match
          case Some(dotCtx) =>
            val named              = nameItems(dotCtx)
            val isRelationOrSchema = named.exists(i => i.kind != CompletionItemKind.Function)
            val values             =
              if isRelationOrSchema || dotCtx.qualifier == List("_") then
                Nil
              else
                valueItems
            dedup(
              if values.nonEmpty || (receiver.exists(_.isDefinition) && !isRelationOrSchema) then
                values
              else
                named
            )
          case None =>
            // Never the keyword list, which can't follow a dot
            dedup(valueItems)
      case None =>
        val at        = math.min(math.max(offset, 0), content.length)
        var wordStart = at
        while wordStart > 0 &&
          (content(wordStart - 1).isLetterOrDigit || content(wordStart - 1) == '_')
        do
          wordStart -= 1
        // The cursor may be inside the word
        var wordEnd = at
        while wordEnd < content.length &&
          (content(wordEnd).isLetterOrDigit || content(wordEnd) == '_')
        do
          wordEnd += 1
        val word     = content.substring(wordStart, wordEnd)
        val position = CompletionPosition.at(content, wordStart)
        // With no name typed yet, `from ` or `select ` doesn't parse, which would hide the models
        // and columns. Complete as if a name were there
        val needsName =
          word.isEmpty &&
            (position == CompletionPosition.Relation || position == CompletionPosition.Value) &&
            !(valueFollows(content, at) && parses(content))
        val text =
          if needsName then
            s"${content.substring(0, at)}${placeholderName}${content.substring(at)}"
          else
            content
        val items = dedup(generalItems(text, at, compiler, from, position)).filterNot(i =>
          // The half-typed word itself, taken for a column of unknown type
          i.label == placeholderName ||
            (i.kind == CompletionItemKind.Field && i.label == word && i.detail == unresolvedType)
        )
        position.sort(items)

    end match

  end complete

  /**
    * The offset of the `.` right before the member name being typed at the cursor, or None when
    * there is none, or it is in a decimal literal (`1.5`), a string, or a comment
    */
  private def memberDotAt(content: String, offset: Int): Option[Int] =
    val at = math.min(math.max(offset, 0), content.length)
    var i  = at
    while i > 0 && (content(i - 1).isLetterOrDigit || content(i - 1) == '_') do
      i -= 1
    val startsWithDigit = i < at && content(i).isDigit
    if i > 0 && content(i - 1) == '.' && !startsWithDigit && !inStringOrComment(content, i - 1) then
      Some(i - 1)
    else
      None

  private def generalItems(
      content: String,
      offset: Int,
      compiler: Compiler,
      from: Int,
      position: CompletionPosition
  ): List[CompletionItem] =
    val items = List.newBuilder[CompletionItem]

    // Tier 1: keywords (always)
    items ++= keywordItems

    // Tier 2: in-file definitions of the statements that parse
    val parseUnit = CompilationUnit.fromWvletString(content)
    var ownNames  = Set.empty[String]
    try
      parseUnit.unresolvedPlan = IgnoredErrors.parse(parseUnit)
      // Not the definition being written, which can't read itself
      ownNames =
        parseUnit
          .unresolvedPlan
          .collectAllNodes
          .collect {
            case m: ModelDef if m.span.containsInclusive(offset) =>
              m.name.fullName
            case v: ValDef if v.span.containsInclusive(offset) =>
              v.name.name
          }
          .toSet
      items ++= definitionItems(parseUnit.unresolvedPlan, Some(offset))
      items ++= loopScopeItems(parseUnit.unresolvedPlan, offset)
    catch
      case e: Throwable =>
        IgnoredErrors.ignore(e)
      // Ignore parse errors — offer whatever we could extract

    // Tier 3: column names via a best-effort full typing pass
    val typedUnit = CompilationUnit.ofEditor(content)
    try
      IgnoredErrors.compile(compiler, typedUnit)
      val plan = typedUnit.resolvedPlan
      if plan.nonEmpty then
        items ++= columnItems(plan, offset, from)
    catch
      case e: Throwable =>
        IgnoredErrors.ignore(e)
      // Ignore typing errors — column completion is opportunistic
    finally
      // Evict the transient snapshot so repeated requests on a long-lived compiler do not
      // accumulate stale symbols that shadow the workspace files
      compiler.releaseUnit(typedUnit)

    // Definitions from the other workspace files (models, table types from an imported
    // catalog, functions). Deliberately outside the typing pass above: a parse error in the
    // current document must not drop them
    // The saved copy of this file is among them, so leave out the definition being written again
    items ++= workspaceDefinitionItems(compiler).filterNot(i => ownNames.contains(i.label))

    items ++= catalogTableItems(compiler)
    // Listing the schemas may ask a remote service
    if position == CompletionPosition.Relation then
      items ++= namespaceItems(compiler)

    // Tier 4: stdlib top-level functions (window ranking functions, ulid_string, ...) with
    // their signatures, then well-known SQL function names
    items ++= stdlibTopLevelItems
    items ++= builtinFunctionItems

    items.result()

  end generalItems

  /**
    * Definitions declared in the workspace source files (already parsed by the typing pass), e.g.
    * models and schema-bound table types generated by `wvlet catalog import`, and in the statements
    * that a session ran
    */
  private def workspaceDefinitionItems(compiler: Compiler): List[CompletionItem] =
    try
      (compiler.compilationUnitsInSourcePaths ++ compiler.global.statementsWithNames)
        .filterNot(_.isPreset)
        .flatMap(unit => definitionItems(unit.unresolvedPlan))
    catch
      case e: Throwable =>
        IgnoredErrors.ignore(e)
        Nil

  /** Whether the text after the cursor continues with a value, as in `select | id` */
  private def valueFollows(content: String, offset: Int): Boolean =
    val rest = content.substring(offset).dropWhile(_.isWhitespace)
    val word = rest.takeWhile(c => c.isLetterOrDigit || c == '_')
    if word.isEmpty then
      rest.headOption.exists(c => "'\"`([".contains(c))
    else
      !keywordItems.exists(_.label == word)

  private def parses(content: String): Boolean =
    try
      ParserPhase.parseOnly(CompilationUnit.fromWvletString(content))
      true
    catch
      case e: Throwable =>
        IgnoredErrors.ignore(e)
        false

  private val placeholderName = "wv_completion_name"

  private val unresolvedType = DataType.UnknownType.typeName.name

  /** The tables of the default catalog that can be read without a schema name */
  private def catalogTableItems(compiler: Compiler): List[CompletionItem] =
    try
      compiler
        .getDefaultCatalog
        .listTableNames(compiler.getDefaultSchema)
        .map(name => CompletionItem(name, CompletionItemKind.Struct, "table"))
        .toList
    catch
      case e: Throwable =>
        IgnoredErrors.ignore(e)
        Nil

  /** The schemas of the default catalog and the other catalogs, which qualify a table name */
  private def namespaceItems(compiler: Compiler): List[CompletionItem] =
    try
      val catalog  = compiler.global.visibleCatalog(compiler.getDefaultCatalog)
      val catalogs = catalog.builtInCatalogNames ++ compiler.global.connectorCatalogs.keys.toSeq
      schemaItems(catalog).filterNot(_.label.equalsIgnoreCase(compiler.getDefaultSchema)) ++
        catalogs.distinct.sorted.map(CompletionItem(_, CompletionItemKind.Module, "catalog"))
    catch
      case e: Throwable =>
        IgnoredErrors.ignore(e)
        Nil

  // The schemas of another database are listed as `<database>.<schema>`
  private def schemaItems(catalog: Catalog): List[CompletionItem] =
    catalog
      .listSchemaNames
      .filter(s => s.nonEmpty && !s.contains('.'))
      .map(CompletionItem(_, CompletionItemKind.Module, "schema"))
      .toList

  /**
    * The tables or schemas after `schema.`, `catalog.`, or `catalog.schema.`
    */
  private def catalogMemberItems(
      qualifier: List[String],
      compiler: Compiler
  ): List[CompletionItem] =
    val default = compiler.global.visibleCatalog(compiler.getDefaultCatalog)
    def tableItems(catalog: Catalog, schema: String): List[CompletionItem] =
      if catalog.schemaExists(schema) then
        catalog
          .listTableNames(schema)
          .map(CompletionItem(_, CompletionItemKind.Struct, "table"))
          .toList
      else
        Nil
    // With the schema of names that have only the catalog, if it can be left out
    def catalogOf(name: String): Option[(Catalog, Option[String])] = default
      .builtInCatalog(name)
      .map(_ -> None)
      .orElse {
        compiler
          .global
          .getRootContext
          .connectorCatalog(name)
          .map(e => e.catalog -> Some(e.defaultSchema))
      }
      .orElse(Option.when(default.catalogName.equalsIgnoreCase(name))(default -> None))
    qualifier match
      case name :: Nil =>
        tableItems(default, name) ++
          catalogOf(name)
            .toList
            .flatMap { (catalog, schema) =>
              schema.toList.flatMap(tableItems(catalog, _)) ++ schemaItems(catalog)
            }
      case name :: schema :: Nil =>
        catalogOf(name).toList.flatMap((catalog, _) => tableItems(catalog, schema))
      case _ =>
        Nil

  end catalogMemberItems

  /** Whether the word that starts at the offset names a relation to read, as after `from` */
  def isRelationAt(content: String, offset: Int): Boolean =
    CompletionPosition.at(content, offset) == CompletionPosition.Relation

  /** Whether the item can be read as a relation, or qualifies the name of one */
  def isRelationItem(i: CompletionItem): Boolean =
    CompletionPosition.isRelation(i) || i.kind == CompletionItemKind.Variable ||
      i.kind == CompletionItemKind.Module

  private lazy val builtinFunctionItems: List[CompletionItem] = BuiltinFunctions
    .allFunctionNames
    .toList
    .sorted
    .map(name => CompletionItem(name, CompletionItemKind.Function, "function"))

  /**
    * The completion detail of a stdlib function entry: its argument list and return type, e.g.
    * `(start: int): string` for an overload taking arguments or `: string` for a bare member
    */
  private def stdlibDetail(d: StdLibFunctionDoc): String =
    val args = d.signature.stripPrefix(d.name)
    val ret  =
      if d.returnType.nonEmpty then
        s": ${d.returnType}"
      else
        ""
    if args.isEmpty && ret.isEmpty then
      "function"
    else
      s"${args}${ret}"

  /** Numeric type names whose member lookup widens to the shared `numeric` type */
  private val numericTypeNames = Set("int", "long", "float", "real", "double", "decimal")

  /**
    * How specific a stdlib definition is to the target engine (lower is more specific), or None for
    * a definition of another engine. Follows FunctionInliner.dialectScore
    */
  private def dialectRank(d: StdLibFunctionDoc, dbType: DBType): Option[Int] =
    val chain = dbType.dialectContextChain
    if d.dialects.isEmpty then
      Some(chain.size)
    else
      Some(chain.indexWhere(d.dialects.contains)).filter(_ >= 0)

  /**
    * Stdlib functions callable on a value of the given types, following the compiler's lookup:
    * numeric types widen to `numeric` and every type to `any`, a function of an earlier type hides
    * the ones of later types with the same name and argument count, and only the definitions for
    * the target engine apply
    */
  private def stdlibMembersOf(typeNames: List[String], dbType: DBType): List[StdLibFunctionDoc] =
    val widened = typeNames.flatMap { t =>
      if numericTypeNames.contains(t) then
        List(t, "numeric")
      else
        List(t)
    }
    val seen = scala.collection.mutable.Set.empty[(String, Int)]
    (widened :+ "any")
      .distinct
      .flatMap { t =>
        val ranked = StdLibIndex
          .membersByType
          .getOrElse(t, Nil)
          .flatMap(d => dialectRank(d, dbType).map(d -> _))
          .filterNot((d, _) => seen.contains((d.name, d.arity)))
        val best = ranked.groupMapReduce((d, _) => (d.name, d.arity))(_._2)(math.min)
        seen ++= best.keys
        ranked
          .collect {
            case (d, rank) if best((d.name, d.arity)) == rank =>
              d
          }
          .sortBy(_.name)
      }

  private def stdlibItems(docs: List[StdLibFunctionDoc]): List[CompletionItem] =
    docs.map(d => CompletionItem(d.name, CompletionItemKind.Function, stdlibDetail(d))).distinct

  private def stdlibMemberItemsOf(typeNames: List[String], context: Context): List[CompletionItem] =
    stdlibItems(stdlibMembersOf(typeNames, context.dbType))

  /** Whether an array function or aggregate applies to elements of the type */
  private def acceptsElement(d: StdLibFunctionDoc, elem: DataType): Boolean =
    val typeName = elem.typeName.name
    d.name match
      case "bool_and" | "bool_or" =>
        typeName == "boolean"
      case "bit_and" | "bit_or" | "bit_xor" =>
        typeName == "int" || typeName == "long"
      case _ =>
        !d.numericElement || elem.isNumeric

  /** Functions that aggregate the values of a column of the given type */
  private def aggregateItems(elementType: DataType, context: Context): List[CompletionItem] =
    stdlibItems(
      stdlibMembersOf(List("array"), context.dbType).filter { d =>
        val category = StdLibCategories.categoryOf(d)
        d.ownerType == "array" && acceptsElement(d, elementType) &&
        (category == StdLibCategories.Aggregate || category == StdLibCategories.Statistical)
      }
    )

  /** Members of a value of the given type: user-defined methods, then stdlib functions */
  private def valueMemberItems(dataType: DataType, context: Context): List[CompletionItem] =
    val typeName = dataType.typeName.name
    val stdlib   = stdlibMembersOf(List(typeName), context.dbType).filter { d =>
      dataType match
        case DataType.ArrayType(elem) =>
          d.ownerType != "array" || !elem.isResolved || acceptsElement(d, elem)
        case _ =>
          true
    }
    userMethodItems(Some(typeName), context) ++ stdlibItems(stdlib)

  private val probeColumn = "wv_completion_receiver"

  /**
    * Compile the receiver and read its data type with `body`, called with the context it was typed
    * in. The type of a function returning its type parameter (`def sum: A`) comes from the value it
    * is called on
    */
  private def withReceiverType(receiver: MemberReceiver, compiler: Compiler)(
      body: (DataType, Seq[NamedType], Context) => List[CompletionItem]
  ): List[CompletionItem] =
    val unit = CompilationUnit.fromWvletString(receiver.probeQuery(probeColumn))
    try
      val result   = IgnoredErrors.compile(compiler, unit)
      val relation = unit
        .resolvedPlan
        .collectAllNodes
        .collectFirst {
          case r: Relation
              if r.relationType.fields.exists(_.name.name == probeColumn) &&
                !r.inputRelationType.fields.exists(_.name.name == probeColumn) =>
            r
        }
      val dataType = relation
        .flatMap(_.relationType.fields.find(_.name.name == probeColumn))
        .map(_.dataType)
      val columns                      = relation.toList.flatMap(_.inputRelationType.fields)
      def probed: List[CompletionItem] = dataType
        // decimal and array[A] can stay unresolved, but their names tell the members
        .filter(t => t.isResolved || StdLibIndex.membersByType.contains(t.typeName.name))
        .toList
        .flatMap(body(_, columns, result.context))
      genericReturn(receiver) match
        case Some((parent, returnsArray)) =>
          withReceiverType(parent, compiler) { (parentType, parentColumns, context) =>
            val elem =
              parentType match
                case DataType.ArrayType(e) =>
                  e
                case other =>
                  other
            // A function of the value's own type (string's concat) hides the array one
            val ownTypes = List(parentType.typeName.name).filter(_ != "array")
            val ownNames =
              stdlibMembersOf(ownTypes, context.dbType).map(_.name) ++
                ownTypes.flatMap(t =>
                  FunctionInliner
                    .memberMethodsInHierarchy(Name.typeName(t), context)
                    .map(_.name.name)
                )
            val isOwn = receiver.lastMember.exists((name, _) => ownNames.contains(name))
            if isOwn then
              probed
            else if returnsArray then
              val array =
                elem match
                  case inner: DataType.ArrayType if receiver.lastMember.exists(_._1 == "flatten") =>
                    inner
                  case _ =>
                    DataType.ArrayType(elem)
              body(array, parentColumns, context)
            else
              body(elem, parentColumns, context)
          }
        case None =>
          probed
      end match
    catch
      case e: Throwable =>
        IgnoredErrors.ignore(e)
        Nil
    finally
      // The context reads the symbols of the unit, so release it after `body`
      compiler.releaseUnit(unit)
    end try

  end withReceiverType

  /**
    * For a receiver that ends with a function returning its element type `A` or `array[A]`, the
    * value the function is called on, and whether it returns an array. The compiler leaves the
    * parameter unbound, or takes the type of an argument (`x.lag(1)`)
    */
  private def genericReturn(receiver: MemberReceiver): Option[(MemberReceiver, Boolean)] = receiver
    .lastMember
    .flatMap { (name, parent) =>
      StdLibIndex
        .membersByType
        .getOrElse("array", Nil)
        .find(_.name == name)
        .map(_.returnType)
        .collect {
          case "A" =>
            parent -> false
          case "array[A]" =>
            parent -> true
        }
    }

  private def receiverMemberItems(
      receiver: MemberReceiver,
      compiler: Compiler
  ): List[CompletionItem] =
    withReceiverType(receiver, compiler) { (dataType, columns, context) =>
      // Any column can be aggregated, not only the grouped ones typed as arrays
      val isExpression = receiver.operator == WvletToken.AGG && receiver.expr.startsWith("(")
      val aggregates   =
        if receiver.canAggregate && dataType.typeName.name != "array" && (
            isExpression ||
              (receiver.isName && columns.exists(_.name.name.equalsIgnoreCase(receiver.expr.trim)))
          )
        then
          aggregateItems(dataType, context)
        else
          Nil
      valueMemberItems(dataType, context) ++ aggregates
    }

  /** All stdlib top-level functions (e.g. row_number, ulid_string) with their signatures */
  private lazy val stdlibTopLevelItems: List[CompletionItem] =
    StdLibIndex
      .allFunctions
      .filter(_.ownerType.isEmpty)
      .map(d => CompletionItem(d.name, CompletionItemKind.Function, stdlibDetail(d)))
      .distinct

  /**
    * The data type name of the column named by the qualifier in the relation enclosing the cursor,
    * used to pick which type's stdlib members to offer after `column.`
    */
  private def qualifierColumnType(plan: LogicalPlan, name: String, offset: Int): Option[String] =
    val relations = plan
      .collectAllNodes
      .collect {
        case r: Relation if r.span.exists =>
          r
      }
    def fieldTypeIn(r: Relation): Option[String] =
      val fields =
        try
          r.inputRelationType.fields ++ r.relationType.fields
        catch
          case e: Throwable =>
            IgnoredErrors.ignore(e)
            Nil
      fields
        .find(f => f.name.name.equalsIgnoreCase(name))
        // An unresolved column (e.g. a reference to an unknown name) has no member set to offer
        .filter(_.dataType.isResolved)
        .map(_.dataType.typeName.name)
    val enclosing  = relations.filter(_.span.containsInclusive(offset)).sortBy(_.span.size)
    val candidates =
      if enclosing.nonEmpty then
        enclosing
      else if relations.nonEmpty then
        // The cursor may sit past the relation being edited (e.g. a trailing `select name.`):
        // fall back to the relation nearest to the cursor
        List(
          relations.minBy { r =>
            if offset < r.span.start then
              r.span.start - offset
            else if offset > r.span.end then
              offset - r.span.end
            else
              0
          }
        )
      else
        Nil
    candidates.iterator.flatMap(fieldTypeIn).nextOption()

  end qualifierColumnType

  /**
    * The member-access context of the cursor: the identifier chain ending at a `.` right before the
    * cursor (optionally followed by a partially typed member name)
    *
    * @param qualifier
    *   The identifier chain before the dot, e.g. `List("sales")` for `from sales.`
    * @param prefix
    *   The partially typed member name after the dot (may be empty)
    * @param dotOffset
    *   0-based offset of the `.` that ends the qualifier
    * @param start
    *   0-based offset of the qualifier, whose names may be in backquotes there
    */
  private[lsp] case class DotContext(
      qualifier: List[String],
      prefix: String,
      dotOffset: Int,
      start: Int
  )

  /**
    * True when the position lies inside a single-line string literal, backquoted identifier, or
    * line comment on its line, where member completion must not trigger (e.g. while typing a file
    * path such as `from 'data.json'`)
    */
  private def inStringOrComment(content: String, pos: Int): Boolean =
    openQuoteAt(content, pos).isDefined

  /**
    * The quote of the single-line string or backquoted name that the position lies in, or `-` in a
    * line comment
    */
  private[lang] def openQuoteAt(content: String, pos: Int): Option[Char] =
    var lineStart = pos
    while lineStart > 0 && content(lineStart - 1) != '\n' do
      lineStart -= 1
    var i           = lineStart
    var inSingle    = false
    var inDouble    = false
    var inBackquote = false
    var comment     = false
    while i < pos && !comment do
      val c = content(i)
      if inSingle then
        inSingle = c != '\''
      else if inDouble then
        inDouble = c != '"'
      else if inBackquote then
        inBackquote = c != '`'
      else
        c match
          case '\'' =>
            inSingle = true
          case '"' =>
            inDouble = true
          case '`' =>
            inBackquote = true
          case '-' if i + 1 < pos && content(i + 1) == '-' =>
            comment = true
          case _ =>
      i += 1
    if inSingle then
      Some('\'')
    else if inDouble then
      Some('"')
    else if inBackquote then
      Some('`')
    else
      Option.when(comment)('-')

  end openQuoteAt

  /**
    * Detect a member-access context at the cursor. Returns None when the cursor is not right after
    * `qualifier.[prefix]`, for decimal literals like `1.5`, or when the dot lies inside a string
    * literal or comment
    */
  private[lsp] def dotContextAt(content: String, offset: Int): Option[DotContext] =
    def isIdentChar(c: Char): Boolean = c.isLetterOrDigit || c == '_'
    val at                            = math.min(math.max(offset, 0), content.length)
    // Scan back over the partially typed member name
    var i = at
    while i > 0 && isIdentChar(content(i - 1)) do
      i -= 1
    if i == 0 || content(i - 1) != '.' || inStringOrComment(content, i - 1) then
      None
    else
      val prefix    = content.substring(i, at)
      val dotOffset = i - 1
      // Collect the identifier chain before the dot
      var parts = List.empty[String]
      var j     = dotOffset
      var valid = true
      while valid && j >= 0 && content(j) == '.' do
        val isQuoted = j > 1 && content(j - 1) == '`'
        var start    = j
        if isQuoted then
          start = content.lastIndexOf('`', j - 2)
        else
          while start > 0 && isIdentChar(content(start - 1)) do
            start -= 1
        if start < 0 || start == j then
          // Nothing before the dot (e.g. `..`)
          valid = false
        else
          parts =
            (
              if isQuoted then
                content.substring(start + 1, j - 1)
              else
                content.substring(start, j)
            ) :: parts
          j = start - 1
      if !valid || parts.isEmpty || parts.forall(_.forall(_.isDigit)) then
        None
      else
        Some(DotContext(parts, prefix, dotOffset, start = j + 1))
    end if

  end dotContextAt

  /**
    * Completion candidates for a member-access context: the columns of the aliased or scanned
    * relation named by the qualifier, the tables of a schema the qualifier names, or the columns of
    * the relation enclosing the cursor as a fallback
    */
  private def memberItems(
      content: String,
      offset: Int,
      dotCtx: DotContext,
      compiler: Compiler
  ): List[CompletionItem] =
    // Blank out the incomplete member access so the rest of the query types normally
    val end     = math.min(dotCtx.dotOffset + 1 + dotCtx.prefix.length, content.length)
    val cleaned =
      content.substring(0, dotCtx.dotOffset) +
        (" " * (end - dotCtx.dotOffset)) + content.substring(end)

    val typedUnit = CompilationUnit.ofEditor(cleaned)
    try
      val result                      = IgnoredErrors.compile(compiler, typedUnit)
      val plan                        = typedUnit.resolvedPlan
      val qualifier                   = dotCtx.qualifier.last
      val (columns, relationTypeName) =
        if plan.isEmpty then
          (Nil, None)
        else
          relationFieldsFor(plan, qualifier, offset)
      def boundTables = boundTableItems(compiler, typedUnit, dotCtx.qualifier)
      // A schema can have the name of a table, whose columns can't be read as relations
      val relations =
        if isRelationAt(content, dotCtx.start) then
          boundTables ++ catalogMemberItems(dotCtx.qualifier, compiler)
        else
          Nil
      if relations.nonEmpty then
        relations
      else if columns.nonEmpty then
        // A relation qualifier offers its columns plus the user-defined methods declared in
        // (or mixed into) the relation's table/type declaration (#2018)
        columns ++ userMethodItems(relationTypeName, result.context)
      else
        val tables = boundTables
        if tables.nonEmpty then
          tables
        else if plan.nonEmpty && qualifier == "_" then
          // `_.` refers to the query input: offer the enclosing relation's columns, the
          // user-defined methods of the input relation's declared type (#2018), plus the
          // aggregation shorthands (array members like count/sum) that apply to `_`
          columnItems(plan, offset) ++
            userMethodItems(contextInputTypeName(plan, offset), result.context) ++
            stdlibMemberItemsOf(List("array"), result.context)
        else
          // A column qualifier gets the user-defined methods of its declared type (e.g. a
          // trait-typed column suggests the trait's defs, #2018) and the stdlib members of its
          // type (e.g. `name.` on a string column suggests upper, trim, ...); the stdlib
          // members widen through `numeric` and `any`
          val columnType =
            if plan.isEmpty then
              None
            else
              qualifierColumnType(plan, qualifier, offset)
          columnType match
            case Some(t) =>
              userMethodItems(Some(t), result.context) ++
                stdlibMemberItemsOf(List(t), result.context)
            case None =>
              // Unknown qualifier: an empty member list is better than misleading suggestions
              Nil
      end if
    catch
      case e: Throwable =>
        IgnoredErrors.ignore(e)
        Nil
    finally
      compiler.releaseUnit(typedUnit)
    end try

  end memberItems

  /**
    * The columns of the relation that the given name refers to in the plan — a relation alias
    * (`from orders as o ... o.`), or a scanned table/model name — paired with the relation's
    * declared type name (when it has a usable one) so user-defined method members can be offered
    * alongside the columns (#2018). When several relations match (e.g. the same alias in multiple
    * queries of one file), the one nearest to the cursor wins. Names are matched
    * case-insensitively, following SQL identifier semantics
    */
  private def relationFieldsFor(
      plan: LogicalPlan,
      name: String,
      offset: Int
  ): (List[CompletionItem], Option[String]) =
    def sameName(a: String, b: String): Boolean = a.equalsIgnoreCase(b)
    def distance(span: Span): Int               =
      if !span.exists then
        Int.MaxValue
      else if offset < span.start then
        span.start - offset
      else if offset > span.end then
        offset - span.end
      else
        0
    def nearestMatch(
        matches: List[(Span, () => (Seq[NamedType], String))]
    ): Option[(Seq[NamedType], String)] = matches
      .sortBy((span, _) => distance(span))
      .iterator
      .flatMap((_, fields) =>
        try
          Some(fields())
        catch
          case e: Throwable =>
            IgnoredErrors.ignore(e)
            None
      )
      .nextOption()

    // Search only the statement nearest the cursor: an alias or table of an unrelated
    // statement in the same file must not shadow the qualifier
    val searchPlan =
      plan match
        case pkg: PackageDef =>
          pkg
            .statements
            .filter(_.span.exists)
            .minByOption(stmt => distance(stmt.span))
            .getOrElse(plan)
        case _ =>
          plan
    val nodes = searchPlan.collectAllNodes
    // Aliases take precedence over table/model names. The relation type's typeName names the
    // underlying declared type even through an alias (AliasedType keeps its base type's name)
    val aliasMatches = nodes.collect {
      case a: AliasedRelation if sameName(a.alias.leafName, name) =>
        (a.span, () => (a.relationType.fields, a.relationType.typeName.name))
    }
    val scanMatches = nodes.collect {
      case t: TableScan if sameName(t.name.name, name) =>
        (t.span, () => (t.columns: Seq[NamedType], t.relationType.typeName.name))
      case m: ModelScan if sameName(m.name.name, name) =>
        (m.span, () => (m.relationType.fields, m.relationType.typeName.name))
    }
    val matched = nearestMatch(aliasMatches).orElse(nearestMatch(scanMatches))
    val items   =
      matched
        .map(_._1)
        .getOrElse(Nil)
        .filter(f => !f.name.isEmpty && f.name.name != "<NoName>")
        .map(f => CompletionItem(f.name.name, CompletionItemKind.Field, f.dataType.typeName.name))
        .distinct
        .toList
    (items, matched.map(_._2).flatMap(declaredTypeName))

  end relationFieldsFor

  /** A usable declared type name: non-empty and not an internal placeholder like `<empty>` */
  private def declaredTypeName(name: String): Option[String] = Option(name).filter(n =>
    n.nonEmpty && !n.startsWith("<")
  )

  /**
    * The declared type name of the query input that `_.` refers to at the cursor: the input
    * relation type name of the enclosing relation (e.g. `events` after `from events`), used to look
    * up user-defined method members (#2018)
    */
  private def contextInputTypeName(plan: LogicalPlan, offset: Int): Option[String] =
    enclosingRelation(plan, offset).flatMap { r =>
      try
        declaredTypeName(r.inputRelationType.typeName.name)
      catch
        case e: Throwable =>
          IgnoredErrors.ignore(e)
          None
    }

  /**
    * Resolve the qualifier of a member access to the name of a declared type whose method members
    * apply: the input relation type for `_`, the scanned/aliased relation's declared type, or the
    * qualifier column's type. Shared with [[HoverProvider]] (#2018)
    */
  private[lsp] def qualifierTypeName(
      plan: LogicalPlan,
      qualifier: String,
      offset: Int
  ): Option[String] =
    if qualifier == "_" then
      contextInputTypeName(plan, offset)
    else
      relationFieldsFor(plan, qualifier, offset)
        ._2
        .orElse(qualifierColumnType(plan, qualifier, offset))

  /**
    * Completion items for the user-defined method members (`def`s in `table` / `trait` / `type`
    * bodies, #2018) of the type named by the qualifier. Methods mixed in through `extends` parents
    * are included via the same hierarchy walk the compiler uses to resolve method calls
    * ([[FunctionInliner.memberMethodsInHierarchy]]); methods inherited from stdlib parents (e.g. a
    * trait extending `string`) surface through the stdlib index instead, so their details and docs
    * match the stdlib items
    */
  private def userMethodItems(typeName: Option[String], context: Context): List[CompletionItem] =
    typeName
      .flatMap(declaredTypeName)
      .toList
      .flatMap { t =>
        try
          val methods = FunctionInliner.memberMethodsInHierarchy(Name.typeName(t), context)
          val (preset, userDefined) = methods.partition(_.compilationUnit.isPreset)
          val userItems             = userDefined.map(m =>
            CompletionItem(m.name.name, CompletionItemKind.Function, methodDetail(m))
          )
          val inheritedStdlibItems =
            // The stdlib members of the type itself are listed by the caller
            val owners = preset.map(_.owner.name.name).distinct.filter(_ != t)
            if owners.isEmpty then
              Nil
            else
              stdlibMemberItemsOf(owners, context)
          userItems ++ inheritedStdlibItems
        catch
          case e: Throwable =>
            IgnoredErrors.ignore(e)
            Nil
      }
      .distinct

  /**
    * The completion detail of a user-defined method: its `(args): ret` signature rendered from the
    * resolved FunctionType, matching the shape of the stdlib member details
    */
  private def methodDetail(m: MethodSymbolInfo): String =
    val sig = methodSignatureOf(m)
    if sig.isEmpty then
      "function"
    else
      sig

  /**
    * The `(args): ret` signature of a method definition (empty when the def declares neither
    * arguments nor a resolved return type). Also used by [[HoverProvider]] for user-defined method
    * hovers
    */
  private[lsp] def methodSignatureOf(m: MethodSymbolInfo): String =
    val args =
      if m.ft.args.isEmpty then
        ""
      else
        m.ft
          .args
          .map(a => s"${a.name.name}: ${a.dataType.typeDescription}")
          .mkString("(", ", ", ")")
    val ret =
      m.ft.returnType match
        case DataType.UnknownType =>
          ""
        case rt =>
          s": ${rt.typeDescription}"
    s"${args}${ret}"

  /**
    * The table types bound to the schema (or catalog.schema) named by the qualifier, collected from
    * the current document and the workspace sources (e.g. `catalog/` files generated by
    * `wvlet catalog import`)
    */
  private def boundTableItems(
      compiler: Compiler,
      currentUnit: CompilationUnit,
      qualifier: List[String]
  ): List[CompletionItem] =
    def bindingMatches(binding: (String, String)): Boolean =
      val (catalog, schema) = binding
      qualifier match
        case s :: Nil =>
          s.equalsIgnoreCase(schema)
        case c :: s :: Nil =>
          c.equalsIgnoreCase(catalog) && s.equalsIgnoreCase(schema)
        case _ =>
          false
    def tableTypes(plan: LogicalPlan): List[CompletionItem] =
      val buf                        = List.newBuilder[CompletionItem]
      def loop(p: LogicalPlan): Unit =
        p match
          case pkg: PackageDef =>
            pkg.statements.foreach(loop)
          case t: TypeDef if t.tableBinding.exists(bindingMatches) =>
            buf += CompletionItem(t.name.name, CompletionItemKind.Struct, "table")
          case _ =>
      loop(plan)
      buf.result()
    try
      val workspaceUnits = compiler.compilationUnitsInSourcePaths.filterNot(_.isPreset)
      (currentUnit :: workspaceUnits).flatMap { u =>
        // Type definitions are syntactic, so fall back to the parsed plan when typing failed
        val plan =
          if u.resolvedPlan.nonEmpty then
            u.resolvedPlan
          else
            u.unresolvedPlan
        tableTypes(plan)
      }
    catch
      case e: Throwable =>
        IgnoredErrors.ignore(e)
        Nil

  end boundTableItems

  /**
    * Remove duplicate candidates, keeping the first occurrence of each label+detail pair. Column
    * and definition candidates (added later) therefore never shadow one another, keyword duplicates
    * are dropped, and per-overload function entries (same label, different signature detail) all
    * survive.
    */
  private def dedup(items: List[CompletionItem]): List[CompletionItem] =
    val seen   = scala.collection.mutable.HashSet.empty[(String, String)]
    val result = List.newBuilder[CompletionItem]
    items.foreach { item =>
      if seen.add((item.label, item.detail)) then
        result += item
    }
    result.result()

end CompletionProvider
