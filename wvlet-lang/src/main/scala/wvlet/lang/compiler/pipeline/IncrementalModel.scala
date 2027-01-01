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
package wvlet.lang.compiler.pipeline

import wvlet.lang.compiler.analyzer.AggregationFunctions
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import scala.util.hashing.MurmurHash3

/**
  * An `incremental` model selected for a build
  *
  * @param name
  *   The model name
  * @param targetName
  *   The relation the model is persisted to ([[BuildModel.targetName]])
  * @param fingerprint
  *   The fingerprint of the model's normalized build statements: a changed definition rebuilds the
  *   model fully
  * @param key
  *   The `primary key` columns of the declarations the model extends: its change is applied by key
  * @param hasReaders
  *   Whether other incremental models read it. Rebuilding such a model writes only the rows that
  *   differ, which its readers then take as its change
  */
case class IncrementalModel(
    name: String,
    targetName: String,
    fingerprint: String,
    key: List[String] = Nil,
    hasReaders: Boolean = false
)

/**
  * The incremental models of a build, by target name, and whether `--full-refresh` rebuilds them
  * all
  *
  * @param fullRebuildFraction
  *   A model is rebuilt fully when the bytes of its sources' changed files (retired plus added)
  *   exceed this fraction of the sources' bytes, and `fullRebuildMinBytes`
  * @param fullRebuildMinBytes
  *   Changes of fewer bytes are always applied incrementally: reading them costs little anyway
  * @param rebuildDiffMaxBytes
  *   A rebuilt model with readers is compared with its stored table, both held in memory, when the
  *   table has at most this many bytes. A larger one is replaced
  * @param contextMicros
  *   The time the models' context functions read (`current_date`, `now()`), in epoch microseconds.
  *   None reads the time the build started
  * @param definitions
  *   The fingerprint of every model of the build whose definition is known, by target name
  */
case class IncrementalBuild(
    models: Map[String, IncrementalModel] = Map.empty,
    fullRefresh: Boolean = false,
    fullRebuildFraction: Double = IncrementalBuild.DefaultFullRebuildFraction,
    fullRebuildMinBytes: Long = IncrementalBuild.DefaultFullRebuildMinBytes,
    rebuildDiffMaxBytes: Long = IncrementalBuild.DefaultRebuildDiffMaxBytes,
    contextMicros: Option[Long] = None,
    definitions: Map[String, String] = Map.empty
):
  def isEmpty: Boolean = models.isEmpty

  /** The incremental model a save to `targetName` builds, if any */
  def modelOf(targetName: String): Option[IncrementalModel] = models.get(targetName)

  def withModels(models: Map[String, IncrementalModel]): IncrementalBuild = copy(models = models)
  def withDefinitions(d: Map[String, String]): IncrementalBuild           = copy(definitions = d)
  def withFullRefresh(fullRefresh: Boolean): IncrementalBuild = copy(fullRefresh = fullRefresh)
  def noFullRefresh(): IncrementalBuild                       = copy(fullRefresh = false)
  def withFullRebuildFraction(f: Double): IncrementalBuild    = copy(fullRebuildFraction = f)
  def withFullRebuildMinBytes(n: Long): IncrementalBuild      = copy(fullRebuildMinBytes = n)
  def withRebuildDiffMaxBytes(n: Long): IncrementalBuild      = copy(rebuildDiffMaxBytes = n)
  def withContextMicros(t: Long): IncrementalBuild            = copy(contextMicros = Some(t))
  def noContextMicros(): IncrementalBuild                     = copy(contextMicros = None)

  /** Whether changes of `changedBytes` over sources of `sourceBytes` cost more than a rebuild */
  def isTooMuchChange(changedBytes: Long, sourceBytes: Long): Boolean =
    changedBytes > fullRebuildMinBytes && changedBytes > fullRebuildFraction * sourceBytes

object IncrementalBuild:
  val empty: IncrementalBuild = IncrementalBuild()

  val DefaultFullRebuildFraction: Double = 0.5
  val DefaultFullRebuildMinBytes: Long   = 8L * 1024 * 1024
  val DefaultRebuildDiffMaxBytes: Long   = 32L * 1024 * 1024

/** What a build does with an incremental model, shown next to the model in the build result */
enum RefreshAction:
  /** Its sources are unchanged since the recorded build, so nothing runs */
  case NoData

  /**
    * The model's change, its query over the changes of its sources, is applied to its table:
    * `changes` rows inserted or deleted, unknown in a dry run, which doesn't compute them
    */
  case Incremental(changes: Option[Long])

  /**
    * The model is rebuilt from its full query, for the given reason. With `diffed`, only the rows
    * that differ from its table are written, and models reading it take them as its change
    */
  case Full(reason: String, diffed: Boolean = false)

  def describe: String =
    this match
      case NoData =>
        "no data"
      case Incremental(Some(n)) =>
        s"incremental (${n} ${
            if n == 1 then
              "change"
            else
              "changes"
          })"
      case Incremental(None) =>
        "incremental"
      case Full(reason, _) =>
        s"full (${reason})"

end RefreshAction

/**
  * The refresh state of an incremental model, stored as table properties of its L-Store table in
  * the build's transaction, so the data and the state always commit together
  *
  * @param fingerprint
  *   [[IncrementalModel.fingerprint]] of the build that wrote the table
  * @param rules
  *   The version of the incremental rules ([[IncrementalState.RulesVersion]])
  * @param base
  *   The version of the model's database the build read (the transaction's read base, not its
  *   commit version)
  * @param sources
  *   The state of each source table the build read
  * @param refreshedAtMillis
  *   When the build ran, in epoch milliseconds
  * @param table
  *   The model's own table after the build's write, as `<table id>:<schema version>:<last file
  *   change>`: any other write to the table since, which keeps these properties, makes it differ
  * @param contextMicros
  *   The build's time that the model's context functions read ([[ContextWindow]]), in epoch
  *   microseconds, for a model that reads it
  */
case class IncrementalState(
    fingerprint: String,
    rules: Int,
    base: Long,
    sources: List[SourceState],
    refreshedAtMillis: Long,
    table: String = "",
    contextMicros: Option[Long] = None
):
  def properties: Map[String, String] =
    Map(
      IncrementalState.FingerprintKey -> fingerprint,
      IncrementalState.RulesKey       -> rules.toString,
      IncrementalState.BaseKey        -> base.toString,
      IncrementalState.SourcesKey     -> sources.map(_.encoded).mkString(","),
      IncrementalState.RefreshedAtKey -> refreshedAtMillis.toString,
      IncrementalState.TableKey       -> table
    ) ++ contextMicros.map(t => IncrementalState.ContextTimeKey -> t.toString)

  def withTable(table: String): IncrementalState = copy(table = table)

  def withContextMicros(t: Long): IncrementalState = copy(contextMicros = Some(t))
  def noContextMicros(): IncrementalState          = copy(contextMicros = None)

/**
  * The state of a source table at the version a build read it
  *
  * @param name
  *   The table key of the source in the model's database
  * @param tableId
  *   The table's catalog id. A table that the same build created has the build's provisional id
  * @param schemaVersion
  *   The table's schema version
  * @param lastFileChange
  *   The version of the table's last file change. A table the same build wrote has the build's
  *   provisional version (its read base + 1), which is its commit version unless another commit
  *   landed during the build
  * @param base
  *   For a source in another L-Store database than the model's, the version of that database the
  *   build read (its transaction's read base). None for a source in the model's database, which the
  *   build read at [[IncrementalState.base]]
  */
case class SourceState(
    name: String,
    tableId: String,
    schemaVersion: Int,
    lastFileChange: Long,
    base: Option[Long] = None
):
  def encoded: String =
    val version = s"${name}:${tableId}:${schemaVersion}:${lastFileChange}"
    base.fold(version)(b => s"${version}:${b}")

  /** Whether the table is at the same version as `other`, wherever its database was read */
  def sameVersion(other: SourceState): Boolean =
    name == other.name && tableId == other.tableId && schemaVersion == other.schemaVersion &&
      lastFileChange == other.lastFileChange

  /**
    * Whether the build that recorded this state wrote the table: its last file change is the
    * provisional version after `modelBase`, the read base of the model's database, or after its own
    * database's
    */
  def writtenByBuild(modelBase: Long): Boolean = lastFileChange > base.getOrElse(modelBase)

object IncrementalState:
  /**
    * The version of the rules that decide a model's action. A newer version rebuilds every
    * incremental model once
    */
  val RulesVersion: Int = 3

  val FingerprintKey: String = "wvlet.incremental.fingerprint"
  val RulesKey: String       = "wvlet.incremental.rules"
  val BaseKey: String        = "wvlet.incremental.base"
  val SourcesKey: String     = "wvlet.incremental.sources"
  val RefreshedAtKey: String = "wvlet.incremental.refreshed_at"
  val TableKey: String       = "wvlet.incremental.table"
  // The build's time a model's context functions read, in epoch microseconds
  val ContextTimeKey: String = "wvlet.incremental.context_time"

  /** The encoded version of a table that [[IncrementalState.table]] records */
  def tableVersion(tableId: String, schemaVersion: Int, lastFileChange: Long): String =
    s"${tableId}:${schemaVersion}:${lastFileChange}"

  /** The state recorded in table properties, or None when they hold no complete state */
  def fromProperties(properties: Map[String, String]): Option[IncrementalState] =
    for
      fingerprint <- properties.get(FingerprintKey)
      rules       <- properties.get(RulesKey).flatMap(_.toIntOption)
      base        <- properties.get(BaseKey).flatMap(_.toLongOption)
      encoded     <- properties.get(SourcesKey)
      sources     <- decodeSources(encoded)
      table       <- properties.get(TableKey)
    yield IncrementalState(
      fingerprint,
      rules,
      base,
      sources,
      properties.get(RefreshedAtKey).flatMap(_.toLongOption).getOrElse(0L),
      table,
      properties.get(ContextTimeKey).flatMap(_.toLongOption)
    )

  private def decodeSources(encoded: String): Option[List[SourceState]] =
    val entries = encoded.split(",").toList.filter(_.nonEmpty)
    val decoded = entries.map { e =>
      e.split(":").toList match
        case name :: id :: version :: change :: Nil =>
          for
            v <- version.toIntOption
            c <- change.toLongOption
          yield SourceState(name, id, v, c)
        case name :: id :: version :: change :: base :: Nil =>
          for
            v <- version.toIntOption
            c <- change.toLongOption
            b <- base.toLongOption
          yield SourceState(name, id, v, c, Some(b))
        case _ =>
          None
    }
    Option.when(decoded.forall(_.isDefined))(decoded.flatten)

  /** The fingerprint of a model's build statements */
  def fingerprintOf(statements: Seq[String]): String =
    val text = statements.mkString(";\n")
    f"${MurmurHash3.stringHash(text, 0x3c6ef372)}%08x${MurmurHash3.stringHash(
        text,
        0x1b873593
      )}%08x"

end IncrementalState

/**
  * The sources of an incremental model's query: the tables it reads, or the reason it can only be
  * rebuilt fully (it reads files, or calls a function whose result changes between builds)
  */
object IncrementalSources:

  /** Functions that return a new value on every call, on any engine */
  val perCallFunctions: Set[String] = Set(
    "random",
    "rand",
    "shuffle",
    "uuid",
    "uuidv4",
    "uuidv7",
    "uuid_string",
    "gen_random_uuid",
    "generate_uuid",
    "nanoid",
    "ulid_string"
  )

  /**
    * Functions whose result changes between builds without any source change. A model calling one
    * is rebuilt fully on every build, except the build's time in one filter ([[ContextWindow]])
    */
  val volatileFunctions: Set[String] =
    perCallFunctions ++
      Set(
        "now",
        "today",
        "current_date",
        "current_time",
        "current_timestamp",
        "localtime",
        "localtimestamp",
        "getdate",
        "sysdate"
      )

  private val perCallSql = s"(?i)\\b(?:${perCallFunctions.toList.sorted.mkString("|")})\\s*\\(".r

  // Volatile calls in SQL text: SQL's special date/time values, and the other functions when called
  private val volatileSql =
    val keywords = List(
      "current_date",
      "current_time",
      "current_timestamp",
      "localtime",
      "localtimestamp"
    )
    val calls = (volatileFunctions -- keywords).toList.sorted
    s"(?i)\\b(?:(${keywords.mkString("|")})\\b|(${calls.mkString("|")})\\s*\\()".r

  /** The names of the tables `body` reads, or the reason it can't be maintained incrementally */
  def of(body: Relation): Either[String, List[String]] =
    val tables  = List.newBuilder[String]
    val reasons = List.newBuilder[String]
    body.traverse {
      case t: TableScan =>
        readOf(t.name.fullName, t.pin).foreach(tables += _)
        pinReason(t.name.fullName, t.pin).foreach(reasons += _)
      case t: TableRef =>
        readOf(t.name.fullName, t.pin).foreach(tables += _)
        pinReason(t.name.fullName, t.pin).foreach(reasons += _)
      case f: FileScan =>
        reasons += s"reads the file ${f.filePath}"
      case f: FileRef =>
        reasons += s"reads the file ${f.filePath}"
      case f: TableFunctionCall =>
        reasons += s"reads ${f.name.fullName}(...)"
      case _: RawSQL =>
        reasons += "runs raw SQL"
      case m: ModelScan =>
        reasons += s"reads model ${m.name.fullName} with arguments"
    }
    body.traverseAllExpressions {
      // The build's time, bound to one value per build (ContextWindow)
      case c if ContextWindow.isContext(c) =>
      case e                               =>
        volatileCall(e).foreach(call => reasons += s"calls ${call}")
    }
    ContextWindow.of(body).left.foreach(reasons += _)
    reasons.result().distinct match
      case Nil =>
        Right(tables.result().distinct)
      case first :: _ =>
        Left(first)

  end of

  /** Whether `e` itself, not its children, calls one of [[perCallFunctions]] */
  def callsPerCall(e: Expression): Boolean =
    e match
      case f: FunctionApply =>
        functionName(f).exists(perCallFunctions.contains)
      case n: NativeExpression =>
        perCallFunctions.contains(n.name)
      case s: InterpolatedString =>
        s.parts
          .exists {
            case p: StringPart =>
              perCallSql.findFirstIn(p.value).isDefined
            case _ =>
              false
          }
      case _ =>
        false

  /**
    * The call that `e` itself makes, not one in its children, when its value differs between two
    * evaluations: another value per row, or the current time
    */
  def volatileCall(e: Expression): Option[String] =
    e match
      case c: CurrentTimeBase =>
        Some(currentTimeName(c))
      case f: FunctionApply =>
        functionName(f).filter(volatileFunctions.contains).map(name => s"${name}()")
      case n: NativeExpression =>
        Some(n.name).filter(volatileFunctions.contains)
      // The SQL body of an inlined function, e.g. `current_date` as sql"cast(now() ...)"
      case s: InterpolatedString =>
        s.parts
          .collect { case p: StringPart =>
            p.value
          }
          .flatMap(volatileSql.findFirstMatchIn(_))
          .headOption
          .map(m => Option(m.group(1)).getOrElse(s"${m.group(2)}()").toLowerCase)
      case _ =>
        None

  // A read at a fixed version doesn't change, so it is no source
  private def readOf(name: String, pin: Option[TablePin]): Option[String] =
    pin match
      case None =>
        Some(name)
      case Some(_) =>
        None

  // A snapshot or a branch may move to other data
  private def pinReason(name: String, pin: Option[TablePin]): Option[String] =
    pin match
      case Some(p @ (TablePin.AtSnapshot(_) | TablePin.AtBranch(_))) =>
        Some(s"reads ${name} ${p.wvlet}")
      // Without `to`, the changes grow with the table
      case Some(c: TablePin.Changes) if c.to.isEmpty || c.since.isDefined =>
        Some(s"reads changes(${name}, ${c.args})")
      case _ =>
        None

  private def currentTimeName(c: CurrentTimeBase): String =
    c match
      case _: CurrentTime =>
        "current_time"
      case _: CurrentDate =>
        "current_date"
      case _: CurrentTimestamp =>
        "current_timestamp"
      case _: CurrentLocalTime =>
        "localtime"
      case _: CurrentLocalTimeStamp =>
        "localtimestamp"

  private def functionName(f: FunctionApply): Option[String] =
    f.base match
      case n: NameExpr =>
        Some(n.leafName.toLowerCase)
      case _ =>
        None

end IncrementalSources

/**
  * How a source scan of a delta term reads its source: at the version the model last read (`Old`),
  * at the version the build reads (`New`), the rows its change inserted (`Inserted`) or deleted
  * (`Deleted`), or no rows (`Empty`)
  */
enum DeltaRead:
  case Old
  case New
  case Inserted
  case Deleted
  case Empty

/**
  * The delta rules of incremental models (DBSP's Z-set algebra, `formal/WvletFormal/Incremental/`).
  * Linear operators (scans, filters, deterministic projections, and `union all`) pass a change
  * through, an inner join is bilinear: Δ(L ⋈ R) = ΔL ⋈ R_new + L_old ⋈ ΔR, and a left join is
  * linear in its left side: Δ(L ⟕ R) = ΔL ⟕ R_new + (L_old ⟕ R_new − L_old ⟕ R_old). The delta plan
  * is a list of ordinary queries ([[terms]]), each adding or removing rows
  */
object IncrementalDelta:

  /** Why `body` has no delta rule yet, or None when every operator has one */
  def noDeltaRule(body: Relation): Option[String] =
    // A key-local operator at the top (an aggregation, `distinct`, or partitioned windows) needs a
    // delta rule for its input
    KeyedDelta.of(body) match
      case Some(Right(k)) =>
        noInputRule(k.input)
      case Some(Left(reason)) =>
        Some(reason)
      case None =>
        noInputRule(body)

  end noDeltaRule

  /**
    * Why `body` has no delta rule as the input of another operator, where an aggregation,
    * `distinct`, and window functions have none
    */
  private[pipeline] def noInputRule(body: Relation): Option[String] =
    def rel(r: Relation): Option[String] =
      r match
        case t: TableScan if t.pin.nonEmpty =>
          Some(s"reading ${t.name.fullName} ${t.pin.get.wvlet}")
        case t: TableRef if t.pin.nonEmpty =>
          Some(s"reading ${t.name.fullName} ${t.pin.get.wvlet}")
        case _: TableScan | _: TableRef | _: EmptyRelation =>
          None
        // Constant rows are a source that never changes
        case v: Values =>
          v.rows.flatMap(exprRule(_)).headOption
        case f: Filter =>
          exprRule(f.filterExpr).orElse(rel(f.child))
        case p @ (
              _: Project | _: Transform | _: AddColumnsToRelation | _: PrependColumnsToRelation |
              _: ExcludeColumnsFromRelation | _: RenameColumnsFromRelation | _: ShiftColumns
            ) =>
          p.childExpressions
            .flatMap(exprRule(_))
            .headOption
            .orElse(rel(p.asInstanceOf[UnaryRelation].child))
        case u: Union if !u.isDistinct =>
          rel(u.left).orElse(rel(u.right))
        case c: Concat =>
          rel(c.left).orElse(rel(c.right))
        case j: Join if hasJoinRule(j) =>
          joinCond(j.cond).orElse(rel(j.left)).orElse(rel(j.right))
        case w @ (_: Query | _: BracedRelation | _: AliasedRelation | _: NamedRelation) =>
          rel(w.asInstanceOf[UnaryRelation].child)
        case other =>
          Some(operatorName(other))

    def joinCond(c: JoinCriteria): Option[String] =
      c match
        case JoinOn(e, _) =>
          exprRule(e)
        case JoinOnEq(keys, _) =>
          keys.flatMap(exprRule(_)).headOption
        case _ =>
          None

    rel(body)

  end noInputRule

  /**
    * Why expression `e` has no delta rule: a window function, a subquery, or an aggregation, unless
    * `allowAggregates` (the items of an aggregation). With `allowWindows` (the items of a
    * projection keyed by its windows' partitions), the operands of a window function need the rule
    */
  private[pipeline] def exprRule(
      e: Expression,
      allowAggregates: Boolean = false,
      allowWindows: Boolean = false
  ): Option[String] =
    def expr(e: Expression): Option[String] =
      e match
        case w: WindowApply if allowWindows =>
          (AggregationFunctions.operandsOf(w.base).getOrElse(List(w.base)) :+ w.window)
            .flatMap(expr)
            .headOption
        case f: FunctionApply if allowWindows && f.window.isDefined =>
          (
            AggregationFunctions.operandsOf(f.copy(window = None)).getOrElse(f.args ++ f.filter) ++
              f.window
          ).flatMap(expr).headOption
        case _: WindowApply =>
          Some("a window function")
        case f: FunctionApply if f.window.isDefined =>
          Some("a window function")
        case _: SubQueryExpression | _: InRelation | _: NotInRelation | _: TupleInRelation |
            _: TupleNotInRelation | _: Exists =>
          Some("a subquery")
        case _ if !allowAggregates && AggregationFunctions.operandsOf(e).isDefined =>
          Some("an aggregation")
        case s: InterpolatedString =>
          s.parts
            .collect { case p: StringPart =>
              p.value
            }
            .collectFirst {
              case t if windowSql.findFirstIn(t).isDefined =>
                "a window function"
              case t if !allowAggregates && aggregateSql.findFirstIn(t).isDefined =>
                "an aggregation"
            }
            .orElse(e.children.flatMap(expr).headOption)
        case _ =>
          e.children.flatMap(expr).headOption
    expr(e)

  end exprRule

  // Inner and cross joins are bilinear, and a left join is linear in its left side. Right and full
  // joins, and an asof join, which picks one match per row, have no rule
  private def hasJoinRule(j: Join): Boolean =
    !j.asof && (
      j.joinType match
        case JoinType.InnerJoin | JoinType.CrossJoin | JoinType.ImplicitJoin | JoinType
              .LeftOuterJoin =>
          true
        case _ =>
          false
    )

  // The source a scan reads, if it isn't pinned
  private def scanOf(r: Relation): Option[String] =
    r match
      case t: TableScan if t.pin.isEmpty =>
        Some(t.name.fullName)
      case t: TableRef if t.pin.isEmpty =>
        Some(t.name.fullName)
      case _ =>
        None

  /**
    * The terms of the delta plan of `body`, whose operators all have a delta rule
    * ([[noDeltaRule]]), that add rows (`plus`) or that remove them: ordinary queries, whose results
    * are the inserted or the deleted rows of the query, before cancelling the rows both sides share
    * (`terms` in the Lean model). A scan of a source gives a term reading its inserted rows, which
    * adds, and one reading its deleted rows, which removes, each when `changed` says the source has
    * such rows. In a term, the scans on the right side of each join it is in read the new version
    * of their sources, those on the left side the old version, and those on the other side of each
    * `union all` no rows. A left join whose right side changed adds its old left side joined with
    * the new right side and removes it joined with the old one, for the left rows the change can
    * affect ([[LeftJoinRestriction]]). `replace` gives the table a scan of a source reads, or None
    * to keep the scan
    */
  def terms(
      body: Relation,
      changed: (String, Boolean) => Boolean,
      replace: (String, DeltaRead) => Option[String],
      plus: Boolean
  ): List[Relation] =
    def reading(r: Relation, read: DeltaRead): Relation =
      if read == DeltaRead.Empty then
        noRows(r, replace(_, read))
      else
        substitute(r, replace(_, read))
    // Each term, and whether it adds rows
    def termsOf(r: Relation): List[(Boolean, Relation)] =
      def each(terms: List[(Boolean, Relation)])(f: Relation => Relation) = terms.map((p, t) =>
        (p, f(t))
      )
      r match
        case s if scanOf(s).nonEmpty =>
          List(true -> DeltaRead.Inserted, false -> DeltaRead.Deleted).collect {
            case (p, read) if changed(scanOf(s).get, p) =>
              (p, reading(s, read))
          }
        case j: Join if j.joinType == JoinType.LeftOuterJoin =>
          val right = termsOf(j.right).map(_._2)
          each(termsOf(j.left))(t => j.copy(left = t, right = reading(j.right, DeltaRead.New))) ++ {
            if right.isEmpty then
              Nil
            else
              val old  = reading(j.left, DeltaRead.Old)
              val left = LeftJoinRestriction.of(j, right).fold(old)(f => Filter(old, f, j.span))
              List(
                true  -> j.copy(left = left, right = reading(j.right, DeltaRead.New)),
                false -> j.copy(left = left, right = reading(j.right, DeltaRead.Old))
              )
          }
        case j: Join =>
          each(termsOf(j.left))(t => j.copy(left = t, right = reading(j.right, DeltaRead.New))) ++
            each(termsOf(j.right))(t => j.copy(left = reading(j.left, DeltaRead.Old), right = t))
        case u: Union =>
          each(termsOf(u.left))(t => u.copy(left = t, right = reading(u.right, DeltaRead.Empty))) ++
            each(termsOf(u.right))(t => u.copy(left = reading(u.left, DeltaRead.Empty), right = t))
        case c: Concat =>
          each(termsOf(c.left))(t => c.copy(left = t, right = reading(c.right, DeltaRead.Empty))) ++
            each(termsOf(c.right))(t => c.copy(left = reading(c.left, DeltaRead.Empty), right = t))
        case u: UnaryRelation =>
          each(termsOf(u.child))(withChild(u, _))
        case _ =>
          Nil
      end match
    end termsOf

    termsOf(body).collect {
      case (p, t) if p == plus =>
        t
    }

  end terms

  /** `u` over `child` instead of its own */
  private[pipeline] def withChild(u: UnaryRelation, child: Relation): Relation = u
    .transformChildren {
      case c if c eq u.child =>
        child
    }
    .asInstanceOf[Relation]

  /**
    * `r` without rows, for its schema: its scans read the empty tables `empty` gives, and a filter
    * drops the constant rows of `values` and of a `select` without `from`, which no scan holds
    */
  def noRows(r: Relation, empty: String => Option[String]): Relation =
    var constant = false
    r.traverse { case _: Values | _: EmptyRelation =>
      constant = true
    }
    val scans = substitute(r, empty)
    if constant then
      Filter(scans, FalseLiteral(r.span), r.span)
    else
      scans

  /**
    * The changed sources that a term of the delta plan reads at the old version: those on the left
    * side of a join whose right side scans a changed source, and for a left join, those on that
    * right side too
    */
  def oldReads(body: Relation, changed: String => Boolean): Set[String] =
    def scans(r: Relation): List[String] =
      val b = List.newBuilder[String]
      r.traverse {
        case s: Relation if scanOf(s).nonEmpty =>
          b += scanOf(s).get
      }
      b.result()
    val reads = Set.newBuilder[String]
    body.traverse { case j: Join =>
      val right = scans(j.right).filter(changed)
      if right.nonEmpty then
        reads ++= scans(j.left).filter(changed)
        if j.joinType == JoinType.LeftOuterJoin then
          reads ++= right
    }
    reads.result()

  // Windows and aggregates in the SQL body of an inlined function
  private val windowSql    = "(?i)\\bover\\s*\\(".r
  private val aggregateSql =
    val names = AggregationFunctions.callNames.toList.sorted
    s"(?i)\\b(${names.mkString("|")})\\s*\\(".r

  private def operatorName(r: Relation): String =
    r match
      case j: Join if j.asof =>
        "asof join"
      case j: Join =>
        j.joinType match
          case JoinType.LeftOuterJoin =>
            "left join"
          case JoinType.RightOuterJoin =>
            "right join"
          case JoinType.FullOuterJoin =>
            "full join"
          case _ =>
            "join"
      case _: GroupBy | _: Agg | _: Count =>
        "aggregation"
      case _: Distinct | _: Dedup =>
        "distinct"
      case u: Union if u.isDistinct =>
        "union"
      case _: Intersect =>
        "intersect"
      case _: Except =>
        "except"
      case _: Sort =>
        "order by"
      case _: Limit | _: Offset =>
        "limit"
      case other =>
        other.nodeName

  /**
    * `body` with every scan of a source replaced by the relation named `replace(name)`, keeping the
    * source's name for the columns qualified by it. Scans that `replace` gives None for stay
    */
  def substitute(body: Relation, replace: String => Option[String]): Relation =
    def to(tmp: String, leaf: String, span: wvlet.lang.api.Span): Relation = AliasedRelation(
      TableRef(DoubleQuotedIdentifier(tmp, span), span),
      NameExpr.fromString(leaf, span),
      None,
      span
    )
    body
      .transformUp {
        case t: TableScan if t.pin.isEmpty && replace(t.name.fullName).nonEmpty =>
          to(replace(t.name.fullName).get, t.name.name, t.span)
        case t: TableRef if t.pin.isEmpty && replace(t.name.fullName).nonEmpty =>
          to(replace(t.name.fullName).get, t.name.leafName, t.span)
      }
      .asInstanceOf[Relation]

end IncrementalDelta
