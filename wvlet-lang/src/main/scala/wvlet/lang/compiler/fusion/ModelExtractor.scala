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
package wvlet.lang.compiler.fusion

import wvlet.lang.api.WvletLangException
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.parser.SqlParser
import wvlet.lang.compiler.parser.WvletParser
import wvlet.lang.model.plan.*

import scala.collection.mutable

/**
  * A query file given to model extraction
  *
  * @param name
  *   the file's name, as reported
  * @param text
  *   its content
  * @param isSQL
  *   whether it is SQL; otherwise Wvlet
  */
case class ExtractionInput(name: String, text: String, isSQL: Boolean)

/**
  * The result of model extraction
  *
  * @param models
  *   the proposed models, each with the queries rewritten to read it
  * @param skipped
  *   the queries no model covers, with the reason
  */
case class ExtractionReport(models: List[FusedModel], skipped: List[(String, String)]):
  /** The report as text: each model, its rewritten queries, then the skipped queries */
  def render: String =
    val b = StringBuilder()
    if models.isEmpty then
      b ++= "-- No shared model found\n"
    models.foreach { m =>
      val tables = m.queries.head.block.tableKey.mkString(", ")
      val how    =
        m.kind match
          case FusionKind.Aggregate =>
            "aggregates"
          case FusionKind.Rows =>
            "joins and filters"
      b ++= s"-- Model ${m.name}: ${how} ${tables} once for ${m.queries.size} queries " +
        s"(${m.queries.map(_.block.source.name).mkString(", ")})\n"
      m.warnings.foreach(w => b ++= s"-- Warning: ${w}\n")
      b ++= m.printModel.trim
      b ++= "\n\n"
      m.queries
        .foreach { q =>
          b ++= s"-- ${q.block.source.name}, reading ${m.name}\n"
          b ++= q.print.trim
          b ++= "\n\n"
        }
    }
    if skipped.nonEmpty then
      b ++= "-- Not covered by a model:\n"
      skipped.foreach((name, reason) => b ++= s"--   ${name}: ${reason}\n")
    b.result().trim + "\n"

  end render

  /**
    * The files to write: `<model>.wv` with each model's definition, and `<query>.wv` with each
    * rewritten query, by path relative to the output folder
    */
  def files: List[(String, String)] =
    // In lower case, since some file systems ignore the case of a name
    val used                         = mutable.HashSet.empty[String]
    def unique(base: String): String =
      var n = base
      var i = 2
      while used.contains(n.toLowerCase) do
        n = s"${base}_${i}"
        i += 1
      used += n.toLowerCase
      n
    models.flatMap { m =>
      val model   = s"${unique(m.name)}.wv" -> (m.printModel.trim + "\n")
      val queries = m
        .queries
        .map { q =>
          val base = SourceIO
            .fileName(q.block.source.name)
            .replaceAll("\\.(wv|sql)", "")
            .replaceAll("[^A-Za-z0-9_]", "_")
          s"${unique(base)}.wv" -> (q.print.trim + "\n")
        }
      model :: queries
    }

end ExtractionReport

/**
  * Model extraction: find the work that several queries repeat and propose shared models for it
  * through [[QueryFusion]]. Queries that read the same tables and group by the same keys share an
  * aggregated model; other queries over the same joined tables share a model of the joined rows.
  * Only the outermost query block of each query is fused.
  */
object ModelExtractor:
  /** The top-level queries of a file, named by the file and, when it has several, their number */
  def parse(input: ExtractionInput): List[QuerySource] =
    val unit =
      if input.isSQL then
        CompilationUnit.fromSqlString(input.text)
      else
        CompilationUnit.fromWvletString(input.text)
    val plan =
      if input.isSQL then
        SqlParser(unit).parse()
      else
        WvletParser(unit).parse()
    val statements =
      plan match
        case p: PackageDef =>
          p.statements
        case other =>
          List(other)
    val queries = statements.collect { case q: Query =>
      q
    }
    val local =
      statements
        .collect {
          case m: ModelDef =>
            m.name.name
          case v: ValDef =>
            v.name.name
          case f: TopLevelFunctionDef =>
            f.functionDef.name.name
          case p: PartialQueryDef =>
            p.name.name
        }
        .map(_.toLowerCase)
        .toSet
    val unsupported = statements.collectFirst {
      case s if !keepsNames(s) =>
        s"its file has a ${s.nodeName} statement"
    }
    if queries.size == 1 then
      List(QuerySource(input.name, queries.head, Some(input.name), local, input.isSQL, unsupported))
    else
      queries
        .zipWithIndex
        .map((q, i) =>
          QuerySource(s"${input.name}#${i + 1}", q, None, local, input.isSQL, unsupported)
        )

  end parse

  /** Whether the names of the queries mean the same without `s`, unlike after `use schema` */
  private def keepsNames(s: LogicalPlan): Boolean =
    s match
      case _: Query | _: ModelDef | _: ValDef | _: TopLevelFunctionDef | _: PartialQueryDef |
          _: FlowDef | _: ShowQuery | _: ExplainPlan | _: UseDevice =>
        true
      case _ =>
        false

  /** The .wv and .sql files of the given files and folders, searched recursively */
  def readInputs(paths: Seq[String]): List[ExtractionInput] =
    def isQueryFile(p: String): Boolean           = p.endsWith(".wv") || p.endsWith(".sql")
    def walk(p: String, depth: Int): List[String] =
      if SourceIO.isDirectory(p) then
        if depth > 32 then
          Nil
        else
          SourceIO
            .listFiles(p)
            .map(SourceIO.fileName)
            .sorted
            .flatMap(f => walk(s"${p}/${f}", depth + 1))
      else if isQueryFile(p) then
        List(p)
      else
        Nil
    paths
      .toList
      .flatMap { p =>
        val path = p.stripSuffix("/")
        if !SourceIO.existsFile(path) then
          throw StatusCode.INVALID_ARGUMENT.newException(s"${path} is not found")
        walk(path, 0)
      }
      .distinct
      .map(f => ExtractionInput(f, SourceIO.readAsString(f), f.endsWith(".sql")))

  /** Write the report's files to `outDir`, which must be new or empty unless `force` */
  def write(report: ExtractionReport, outDir: String, force: Boolean): List[String] =
    val dir = outDir.stripSuffix("/")
    if SourceIO.existsFile(dir) && SourceIO.listFiles(dir).nonEmpty && !force then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${dir} is not empty: choose a new folder, or add --force to overwrite its files"
        )
    report
      .files
      .map { (path, content) =>
        val f = s"${dir}/${path}"
        SourceIO.writeString(f, content)
        f
      }

  /** Extract models from the queries of the given files */
  def extract(inputs: Seq[ExtractionInput]): ExtractionReport = extractFrom(inputs.flatMap(parse))

  /** Extract models from parsed queries */
  def extractFrom(sources: Seq[QuerySource]): ExtractionReport =
    val skipped = List.newBuilder[(String, String)]
    val blocks  = List.newBuilder[QueryBlock]
    sources.foreach { s =>
      QueryBlock.of(s) match
        case Right(b) =>
          refusalToPrint(s.print) match
            case Some(reason) =>
              skipped += s.name -> reason
            case None =>
              blocks += b
        case Left(reason) =>
          skipped += s.name -> s"unsupported: ${reason}"
    }
    val models                          = List.newBuilder[FusedModel]
    val modelNames                      = mutable.HashSet.empty[String]
    def modelName(base: String): String =
      var n = base
      var i = 2
      while modelNames.contains(n) do
        n = s"${base}_${i}"
        i += 1
      modelNames += n
      n
    def labels(n: Int): List[String] = (1 to n).map(i => s"q${i}").toList

    // Why a query can't read its model, by its name
    val refusals = mutable.HashMap.empty[String, String]

    /** The model of the queries whose rewrite can be printed */
    def fusePrintable(part: List[QueryBlock])(
        fuse: List[QueryBlock] => Either[String, FusedModel]
    ): Either[String, FusedModel] = fuse(part).flatMap { m =>
      val refused = m
        .queries
        .flatMap(q => refusalToPrint(q.print).map(reason => q.block.source.name -> reason))
      refusals ++= refused
      refusalToPrint(m.printModel) match
        case Some(reason) =>
          refusals ++= m.queries.map(_.block.source.name -> reason)
          Left(reason)
        case None if refused.isEmpty =>
          Right(m)
        case None =>
          val names = refused.map(_._1).toSet
          val rest  = part.filterNot(b => names.contains(b.source.name))
          if rest.size < 2 then
            Left(refused.head._2)
          else
            fusePrintable(rest)(fuse)
    }

    val position = sources.map(_.name).zipWithIndex.toMap
    val groups   = blocks
      .result()
      .groupBy(_.tableKey)
      .values
      .toList
      .flatMap { group =>
        // A + with a text means something else in each language
        if group.flatMap(_.source.textAdditionLanguage).distinct.size > 1 then
          val (sql, wv) = group.partition(_.source.isSQL)
          List(sql, wv)
        else
          List(group)
      }
      .sortBy(g => position(g.head.source.name))
    groups.foreach { group =>
      if group.size < 2 then
        group.foreach(b => skipped += b.source.name -> "no other query reads the same tables")
      else
        var remaining = group
        val ref       = group.head
        val main      = ref.tables.head.name.split('.').last

        // Aggregate fusion: by the set of grouping keys
        group
          .filter(_.agg.isDefined)
          .groupBy(b => QueryFusion.groupingKeySet(b, ref))
          .toList
          .collect {
            case (Some(keys), part) if part.size >= 2 =>
              part
          }
          .sortBy(p => group.indexOf(p.head))
          .foreach { part =>
            val keyNames = part.head.agg.get.keyNames
            val base     =
              if keyNames.isEmpty then
                s"${main}_totals"
              else
                s"${main}_by_${keyNames.mkString("_")}"
            fusePrintable(part)(p => QueryFusion.fuseAggregates(base, p, labels(p.size))) match
              case Right(model) =>
                val named = rename(model, modelName(base))
                models += named
                remaining = remaining.filterNot(b => named.queries.exists(_.block eq b))
              case _ =>
          }

        // Row fusion: over joined tables only, which is the work worth sharing
        if ref.hasJoin then
          val fusible = remaining.filter(b => QueryFusion.rowsRefusal(b).isEmpty)
          fusible
            .groupBy(b => QueryFusion.joinKeySet(b, ref))
            .toList
            .collect {
              case (Some(_), part) if part.size >= 2 =>
                part
            }
            .sortBy(p => group.indexOf(p.head))
            .foreach { part =>
              val base = s"${ref.tables.map(_.name.split('.').last).mkString("_")}_rows"
              fusePrintable(part)(p => QueryFusion.fuseRows(base, p, labels(p.size))) match
                case Right(model) =>
                  val named = rename(model, modelName(base))
                  models += named
                  remaining = remaining.filterNot(b => named.queries.exists(_.block eq b))
                case Left(_) =>
            }
        remaining.foreach { b =>
          val reason =
            if !ref.hasJoin && b.agg.isEmpty then
              "a single-table query without aggregation is not worth a model"
            else
              QueryFusion
                .rowsRefusal(b)
                .getOrElse("no other query shares its joins or grouping keys")
          skipped += b.source.name -> reason
        }
    }
    // A query a model left out says why, instead of the generic reason
    val leftOut = models.result().flatMap(_.leftOut).toMap
    val reasons = skipped
      .result()
      .map((n, r) => n -> refusals.getOrElse(n, leftOut.getOrElse(n, r)))
    ExtractionReport(models.result(), reasons.sortBy(s => position(s._1)))

  end extractFrom

  /** Why the text can't be written as Wvlet, if so */
  private def refusalToPrint(print: => String): Option[String] =
    try
      print
      None
    catch
      case e: WvletLangException if e.statusCode == StatusCode.NOT_IMPLEMENTED =>
        Some(e.getMessage)

  /** The model with its name and the queries' references to it renamed */
  private def rename(m: FusedModel, name: String): FusedModel =
    if m.name == name then
      m
    else
      m.copy(
        name = name,
        queries = m
          .queries
          .map { q =>
            q.copy(rewritten =
              q.rewritten
                .transform {
                  case t: TableRef if t.name.fullName == m.name =>
                    t.copy(name = ColumnRefs.ident(name))
                }
                .asInstanceOf[Query]
            )
          }
      )

end ModelExtractor
