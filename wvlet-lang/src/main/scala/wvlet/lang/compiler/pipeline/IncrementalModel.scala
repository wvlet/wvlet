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
  */
case class IncrementalModel(name: String, targetName: String, fingerprint: String)

/**
  * The incremental models of a build, by target name, and whether `--full-refresh` rebuilds them
  * all
  *
  * @param fullRebuildFraction
  *   A model is rebuilt fully when the bytes of its sources' changed files (retired plus added)
  *   exceed this fraction of the sources' bytes, and `fullRebuildMinBytes`
  * @param fullRebuildMinBytes
  *   Changes of fewer bytes are always applied incrementally: reading them costs little anyway
  */
case class IncrementalBuild(
    models: Map[String, IncrementalModel] = Map.empty,
    fullRefresh: Boolean = false,
    fullRebuildFraction: Double = IncrementalBuild.DefaultFullRebuildFraction,
    fullRebuildMinBytes: Long = IncrementalBuild.DefaultFullRebuildMinBytes
):
  def isEmpty: Boolean = models.isEmpty

  /** The incremental model a save to `targetName` builds, if any */
  def modelOf(targetName: String): Option[IncrementalModel] = models.get(targetName)

  def withModels(models: Map[String, IncrementalModel]): IncrementalBuild = copy(models = models)
  def withFullRefresh(fullRefresh: Boolean): IncrementalBuild = copy(fullRefresh = fullRefresh)
  def noFullRefresh(): IncrementalBuild                       = copy(fullRefresh = false)
  def withFullRebuildFraction(f: Double): IncrementalBuild    = copy(fullRebuildFraction = f)
  def withFullRebuildMinBytes(n: Long): IncrementalBuild      = copy(fullRebuildMinBytes = n)

  /** Whether changes of `changedBytes` over sources of `sourceBytes` cost more than a rebuild */
  def isTooMuchChange(changedBytes: Long, sourceBytes: Long): Boolean =
    changedBytes > fullRebuildMinBytes && changedBytes > fullRebuildFraction * sourceBytes

object IncrementalBuild:
  val empty: IncrementalBuild = IncrementalBuild()

  val DefaultFullRebuildFraction: Double = 0.5
  val DefaultFullRebuildMinBytes: Long   = 8L * 1024 * 1024

/** What a build does with an incremental model, shown next to the model in the build result */
enum RefreshAction:
  /** Its sources are unchanged since the recorded build, so nothing runs */
  case NoData

  /**
    * The model's change, its query over the changes of its sources, is applied to its table:
    * `changes` rows inserted or deleted, unknown in a dry run, which doesn't compute them
    */
  case Incremental(changes: Option[Long])

  /** The model is rebuilt from its full query, for the given reason */
  case Full(reason: String)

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
      case Full(reason) =>
        s"full (${reason})"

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
  */
case class IncrementalState(
    fingerprint: String,
    rules: Int,
    base: Long,
    sources: List[SourceState],
    refreshedAtMillis: Long,
    table: String = ""
):
  def properties: Map[String, String] = Map(
    IncrementalState.FingerprintKey -> fingerprint,
    IncrementalState.RulesKey       -> rules.toString,
    IncrementalState.BaseKey        -> base.toString,
    IncrementalState.SourcesKey     -> sources.map(_.encoded).mkString(","),
    IncrementalState.RefreshedAtKey -> refreshedAtMillis.toString,
    IncrementalState.TableKey       -> table
  )

  def withTable(table: String): IncrementalState = copy(table = table)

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
  val RulesVersion: Int = 1

  val FingerprintKey: String = "wvlet.incremental.fingerprint"
  val RulesKey: String       = "wvlet.incremental.rules"
  val BaseKey: String        = "wvlet.incremental.base"
  val SourcesKey: String     = "wvlet.incremental.sources"
  val RefreshedAtKey: String = "wvlet.incremental.refreshed_at"
  val TableKey: String       = "wvlet.incremental.table"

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
      table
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

  /**
    * Functions whose result changes between builds without any source change. A model calling one
    * is rebuilt fully on every build
    */
  val volatileFunctions: Set[String] = Set(
    "random",
    "rand",
    "uuid",
    "uuidv4",
    "uuidv7",
    "gen_random_uuid",
    "nanoid",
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
      case s: Subscribe =>
        reasons += "uses subscribe()"
    }
    body.traverseExpressions {
      case c: CurrentTimeBase =>
        reasons += s"calls ${currentTimeName(c)}"
      case f: FunctionApply if functionName(f).exists(volatileFunctions.contains) =>
        reasons += s"calls ${functionName(f).get}()"
      // The SQL body of an inlined function, e.g. `current_date` as sql"cast(now() ...)"
      case s: InterpolatedString =>
        s.parts
          .collect { case p: StringPart =>
            p.value
          }
          .flatMap(volatileSql.findFirstMatchIn(_))
          .headOption
          .foreach { m =>
            val call = Option(m.group(1)).getOrElse(s"${m.group(2)}()")
            reasons += s"calls ${call.toLowerCase}"
          }
    }
    reasons.result().distinct match
      case Nil =>
        Right(tables.result().distinct)
      case first :: _ =>
        Left(first)

  end of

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
  * The delta rules of incremental models (DBSP's Z-set algebra, `formal/WvletFormal/Incremental/`).
  * A linear query (scans, filters, deterministic projections, and `union all`) is its own
  * incremental version: its change is the query evaluated over the changes of its sources, so the
  * delta plan is the model's query with each source scan replaced by that source's change
  */
object IncrementalDelta:

  /** Why `body` has no delta rule yet, or None when it is linear */
  def nonLinear(body: Relation): Option[String] =
    def rel(r: Relation): Option[String] =
      r match
        case t: TableScan if t.pin.nonEmpty =>
          Some(s"reading ${t.name.fullName} ${t.pin.get.wvlet}")
        case t: TableRef if t.pin.nonEmpty =>
          Some(s"reading ${t.name.fullName} ${t.pin.get.wvlet}")
        case _: TableScan | _: TableRef | _: EmptyRelation =>
          None
        case f: Filter =>
          expr(f.filterExpr).orElse(rel(f.child))
        case p @ (
              _: Project | _: Transform | _: AddColumnsToRelation | _: PrependColumnsToRelation |
              _: ExcludeColumnsFromRelation | _: RenameColumnsFromRelation | _: ShiftColumns
            ) =>
          p.childExpressions
            .flatMap(expr)
            .headOption
            .orElse(rel(p.asInstanceOf[UnaryRelation].child))
        case u: Union if !u.isDistinct =>
          rel(u.left).orElse(rel(u.right))
        case c: Concat =>
          rel(c.left).orElse(rel(c.right))
        case w @ (_: Query | _: BracedRelation | _: AliasedRelation | _: NamedRelation) =>
          rel(w.asInstanceOf[UnaryRelation].child)
        case other =>
          Some(operatorName(other))

    def expr(e: Expression): Option[String] =
      e match
        case _: WindowApply =>
          Some("a window function")
        case f: FunctionApply if f.window.isDefined =>
          Some("a window function")
        case _: SubQueryExpression | _: InRelation | _: NotInRelation | _: TupleInRelation |
            _: TupleNotInRelation | _: Exists =>
          Some("a subquery")
        case _ if AggregationFunctions.operandsOf(e).isDefined =>
          Some("an aggregation")
        case s: InterpolatedString =>
          s.parts
            .collect { case p: StringPart =>
              p.value
            }
            .collectFirst {
              case t if windowSql.findFirstIn(t).isDefined =>
                "a window function"
              case t if aggregateSql.findFirstIn(t).isDefined =>
                "an aggregation"
            }
            .orElse(e.children.flatMap(expr).headOption)
        case _ =>
          e.children.flatMap(expr).headOption

    rel(body)

  end nonLinear

  // Windows and aggregates in the SQL body of an inlined function
  private val windowSql    = "(?i)\\bover\\s*\\(".r
  private val aggregateSql =
    val names = (AggregationFunctions.aggregates ++ AggregationFunctions.statistics).toList.sorted
    s"(?i)\\b(${names.mkString("|")})\\s*\\(".r

  private def operatorName(r: Relation): String =
    r match
      case _: Join =>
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
      case _: Values =>
        "values"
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
