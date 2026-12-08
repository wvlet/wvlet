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
  */
case class IncrementalBuild(
    models: Map[String, IncrementalModel] = Map.empty,
    fullRefresh: Boolean = false
):
  def isEmpty: Boolean = models.isEmpty

  /** The incremental model a save to `targetName` builds, if any */
  def modelOf(targetName: String): Option[IncrementalModel] = models.get(targetName)

  def withFullRefresh(fullRefresh: Boolean): IncrementalBuild = copy(fullRefresh = fullRefresh)
  def noFullRefresh(): IncrementalBuild                       = copy(fullRefresh = false)

object IncrementalBuild:
  val empty: IncrementalBuild = IncrementalBuild()

/** What a build does with an incremental model, shown next to the model in the build result */
enum RefreshAction:
  /** Its sources are unchanged since the recorded build, so nothing runs */
  case NoData

  /** The model is rebuilt from its full query, for the given reason */
  case Full(reason: String)

  def describe: String =
    this match
      case NoData =>
        "no data"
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
  */
case class SourceState(name: String, tableId: String, schemaVersion: Int, lastFileChange: Long):
  def encoded: String = s"${name}:${tableId}:${schemaVersion}:${lastFileChange}"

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
