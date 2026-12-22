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
package wvlet.lang.runner.editor

import wvlet.lang.api.LinePosition
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.api.TracedError
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.SourceLocator
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.compiler.query.QuerySelector
import wvlet.lang.model.plan.*
import wvlet.lang.runner.*
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogLevel

import scala.collection.mutable.ListBuffer
import scala.util.control.NonFatal

/**
  * Runs the text of an editor on the in-process engine. Tables saved by a run stay visible to the
  * next one; definitions don't, since each run compiles the text and the other files of the
  * workspace anew.
  *
  * @param baseDir
  *   the folder that relative paths in queries resolve against
  * @param sourceFolder
  *   the workspace folder whose other `.wv` files queries can use
  */
class EditorSession(baseDir: String, sourceFolder: Option[String]) extends AutoCloseable:
  // No profiles, and only this engine. See adr/2026-11-30-vscode-query-runner.md
  private val config  = ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true)
  private val profile = Profile("editor", List(config))
  private val workEnv = WorkEnv(baseDir, logLevel = LogLevel.OFF)
  private val session = WvletEngineSession(config, baseDir)

  // The units of the workspace are listed per run, so the compiler itself has only the stdlib
  private val compiler =
    val c = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = DBType.Wvlet)
        .withOtherEngines(false)
    )
    c.setDefaultCatalog(session.catalog)
    c.setDefaultSchema("main")
    c

  private val connectorProvider = SqlConnectorProvider(profile)
  private val outputs           = ListBuffer.empty[EditorOutput]

  private val executor =
    new PlanExecutor(
      connectorProvider,
      profile,
      workEnv,
      initialEngineSessions = Map(config -> session)
    ):
      override protected def onResult(result: QueryResult): Unit = EditorOutput
        .of(result)
        .foreach(outputs += _)
      override protected def printOutput(text: String): Unit =
        outputs += EditorOutput(kind = "text", message = Some(text.trim))

  /**
    * Run the statement at `position`, or every statement when it is empty. Errors are part of the
    * response, after the results produced before them
    *
    * @param path
    *   the path of the edited file. `text` is compiled in place of its saved copy
    */
  def run(
      text: String,
      path: String,
      position: Option[LinePosition],
      maxRows: Int
  ): EditorResponse =
    outputs.clear()
    val docPath = EditorSession.normalize(path)
    // The statement being run, where an error without a location links to
    var current: Option[LinePosition] = None
    // The place in the sources of an error without a location
    var located: Option[SourceLocation] = None
    try
      compiled(text, docPath, position) match
        case None =>
          EditorResponse(status = "empty")
        case Some(c) =>
          try
            executor.setRowLimit(maxRows)
            c.statements
              .foreach { s =>
                current = Some(s.position)
                try
                  executor.execute(
                    ExecutionPlanner.plan(c.unit, s.plan)(using c.context),
                    c.context
                  )
                catch
                  // While the units are in the compiler
                  case NonFatal(e) if EditorOutput.error(e).path.isEmpty =>
                    located = placeOf(e, c, s)
                    throw e
              }
            EditorResponse(status = "done", outputs = outputs.toList)
          finally
            c.release()
    catch
      case e: WvletLangException if e.statusCode == StatusCode.QUERY_CANCELLED =>
        EditorResponse(status = "cancelled", outputs = outputs.toList)
      case NonFatal(e) =>
        val error = withLocation(
          located.foldLeft(EditorOutput.error(e))(_.at(_)),
          docPath,
          current.orElse(position.map(p => startOfQueryAt(text, p).getOrElse(p)))
        )
        val results = outputs.toList :+ error
        // Finding the cause reads the folder again, and must not lose the results
        val causes =
          try
            brokenDefinitions(error, docPath)
          catch
            case NonFatal(_) =>
              Nil
        EditorResponse(status = "error", outputs = results ++ causes)
    finally
      // The session can live long without another run
      outputs.clear()
    end try

  end run

  // A val or a query to run
  private case class Selected(
      plan: LogicalPlan,
      parsed: LogicalPlan,
      range: Span,
      position: LinePosition
  ):
    def isVal: Boolean = plan.isInstanceOf[ValDef]

  private class Compiled(
      val unit: CompilationUnit,
      others: List[CompilationUnit],
      val context: Context,
      val statements: List[Selected]
  ):
    def release(): Unit = (unit :: others).foreach(compiler.releaseUnit)

  private def otherUnits(docPath: String): List[CompilationUnit] = sourceFolder
    .toList
    .flatMap { folder =>
      CompilationUnit.fromPath(folder) ++ CompilationUnit.fromCatalogPath(s"${folder}/catalog")
    }
    .distinctBy(_.sourceFile.file.path)
    .filterNot(u => EditorSession.samePath(u.sourceFile.file.path, docPath))

  /**
    * Compile the text. A type error in another query of the text must not stop the one at the
    * cursor, so when the text fails, compile it again without the other queries. Those that define
    * a name (`select as`) stay, or the query would read another table of that name
    */
  private def compiled(
      text: String,
      docPath: String,
      position: Option[LinePosition]
  ): Option[Compiled] =
    try
      compileText(text, docPath, position)
    catch
      case NonFatal(e) =>
        position.flatMap(withoutOtherQueries(text, _)) match
          case Some(rest) =>
            try
              compileText(rest, docPath, position)
            catch
              case NonFatal(e2) if position.exists(isInQuery(e2, text, docPath, _)) =>
                throw e2
              case NonFatal(_) =>
                throw e
          case None =>
            throw e

  private def compileText(
      text: String,
      docPath: String,
      position: Option[LinePosition]
  ): Option[Compiled] =
    val unit   = CompilationUnit(SourceFile.fromString(docPath, text))
    val others = otherUnits(docPath)
    var kept   = false
    try
      // Throws only for the errors of the edited text. A query that uses a broken file fails later
      val result = compiler.compileInternal(
        compiler.compilationUnitsInSourcePaths ++ others :+ unit,
        contextUnit = Some(unit)
      )
      val context = result
        .context
        .withCompilationUnit(unit)
        .withDebugRun(true)
        .newContext(Symbol.NoSymbol)
      val selected = selectStatements(unit, position)
      kept = selected.isDefined
      selected.map(Compiled(unit, others, context, _))
    finally
      if !kept then
        (unit :: others).foreach(compiler.releaseUnit)

  /**
    * The statement at the position and the vals above it, or all of them. None when no query is at
    * the position. The cursor can be anywhere in a statement's text, which only the unresolved plan
    * knows
    */
  private def selectStatements(
      unit: CompilationUnit,
      position: Option[LinePosition]
  ): Option[List[Selected]] =
    val src        = unit.sourceFile
    val ranges     = QuerySelector.runnableStatements(unit.unresolvedPlan)
    val statements =
      unit.resolvedPlan match
        case p: PackageDef =>
          p.statements
            .flatMap {
              case stmt if stmt.isInstanceOf[ValDef] || QuerySelector.isRunnable(stmt) =>
                val (parsed, range) = ranges
                  .find((s, _) => s.span == stmt.span)
                  .getOrElse(unit.unresolvedPlan -> stmt.span)
                Some(Selected(stmt, parsed, range, src.sourceLocationAt(range.start).position))
              case _ =>
                None
            }
        case _ =>
          Nil
    position match
      case None =>
        Some(statements)
      case Some(pos) =>
        val offset = src.offsetAt(pos)
        val i      = statements.indexWhere(s => !s.isVal && s.range.containsInclusive(offset))
        Option.when(i >= 0) {
          statements.take(i).filter(_.isVal) :+ statements(i)
        }

  end selectStatements

  private def definesName(stmt: LogicalPlan): Boolean =
    var found = false
    stmt.traverse { case _: SelectAsAlias =>
      found = true
    }
    found

  // The text with the other queries than the one at the position blanked, keeping the positions.
  // None when the text doesn't parse, or the position is on no query
  private def withoutOtherQueries(text: String, pos: LinePosition): Option[String] =
    try
      val unit       = CompilationUnit(SourceFile.fromString("selected.wv", text))
      val statements = QuerySelector.runnableStatements(ParserPhase.parseOnly(unit))
      val offset     = unit.sourceFile.offsetAt(pos)
      statements
        .find((_, range) => range.containsInclusive(offset))
        .map { selected =>
          val chars = text.toCharArray
          for
            s <- statements
            if (s ne selected) && !definesName(s._1)
            i <- s._2.start until s._2.end.min(chars.length)
          do
            if chars(i) != '\n' && chars(i) != '\r' && !selected._2.contains(i) then
              chars(i) = ' '
          String(chars)
        }
    catch
      case NonFatal(_) =>
        None

  // Where an error of the engine is, which can be in another file's definition
  private def placeOf(e: Throwable, c: Compiled, s: Selected): Option[SourceLocation] =
    try
      SourceLocator.locate(
        TracedError.nodesOf(e),
        c.unit,
        s.parsed,
        c.context.global.getAllCompilationUnits,
        columnNotFound =
          e match
            case w: WvletLangException =>
              w.statusCode == StatusCode.COLUMN_NOT_FOUND
            case _ =>
              false
      )
    catch
      case NonFatal(_) =>
        None

  // Whether the error is of the query at the position: in its text, or in no known place or another
  // file, as the text had no other queries when it was compiled
  private def isInQuery(e: Throwable, text: String, docPath: String, pos: LinePosition): Boolean =
    e match
      case w: WvletLangException
          if w.sourceLocation.path == docPath && !w.sourceLocation.position.isEmpty =>
        val loc = w.sourceLocation.position
        val src = SourceFile.fromString(docPath, text)
        src.ensureLoaded
        queryAt(text, pos).exists(_.containsInclusive(src.offsetAt(loc)))
      case w: WvletLangException =>
        true
      case _ =>
        false

  private def startOfQueryAt(text: String, pos: LinePosition): Option[LinePosition] =
    try
      val src = SourceFile.fromString("selected.wv", text)
      src.ensureLoaded
      queryAt(text, pos).map(q => src.sourceLocationAt(q.start).position)
    catch
      case NonFatal(_) =>
        None

  private def queryAt(text: String, pos: LinePosition): Option[Span] =
    val unit       = CompilationUnit(SourceFile.fromString("selected.wv", text))
    val statements = QuerySelector.runnableStatements(ParserPhase.parseOnly(unit))
    val offset     = unit.sourceFile.offsetAt(pos)
    statements.map(_._2).find(_.containsInclusive(offset))

  // An error without a location (e.g. one of the engine) links to the statement
  private def withLocation(
      o: EditorOutput,
      path: String,
      position: Option[LinePosition]
  ): EditorOutput =
    position match
      case Some(pos) if o.path.isEmpty =>
        o.copy(path = Some(path), line = pos.line, column = pos.column)
      case _ =>
        o

  // A query fails to find a name when the file that defines it is broken, so show that error too
  private def brokenDefinitions(error: EditorOutput, docPath: String): List[EditorOutput] =
    val names = error.message.getOrElse("").split("[^A-Za-z0-9_]+").toSet
    otherUnits(docPath).flatMap { unit =>
      try
        ParserPhase.parseOnly(unit)
        None
      catch
        case NonFatal(e) =>
          // Line by line, since Scala.js has no multi-line regular expressions by default
          val defined = unit
            .sourceFile
            .getContentAsString
            .linesIterator
            .flatMap(EditorSession.definition.findFirstMatchIn(_).map(_.group(1)))
          Option.when(defined.exists(names.contains))(EditorOutput.error(e))
    }

  override def close(): Unit =
    executor.close()
    connectorProvider.close()

end EditorSession

object EditorSession:
  private val definition = raw"^\s*(?:model|type|def|val|table|trait|flow)\s+([A-Za-z0-9_]+)".r

  private def normalize(path: String): String = path.replace('\\', '/')

  // Windows paths are case-insensitive (e.g. the drive letter's case)
  private def samePath(a: String, b: String): Boolean =
    val (x, y) = (normalize(a), normalize(b))
    if x.matches("^[A-Za-z]:/.*") then
      x.equalsIgnoreCase(y)
    else
      x == y

/**
  * The response of a run
  *
  * @param status
  *   `done`, `error` (the error follows the results), `cancelled`, or `empty` when no runnable
  *   statement is at the cursor. The errors of broken files that define what the query uses follow
  *   the error
  */
case class EditorResponse(status: String, outputs: List[EditorOutput] = Nil)

case class EditorColumn(name: String, typeName: String, numeric: Boolean)

/**
  * An output of a run: `kind` is `table`, `test`, `text`, `warning`, or `error`. Cells are display
  * strings, since JSON numbers lose the digits of large integers, and None is NULL.
  */
case class EditorOutput(
    kind: String,
    columns: List[EditorColumn] = Nil,
    rows: List[List[Option[String]]] = Nil,
    rowCount: String = "",
    truncated: Boolean = false,
    passed: Boolean = false,
    message: Option[String] = None,
    path: Option[String] = None,
    line: Int = 0,
    column: Int = 0
):
  private[editor] def at(loc: SourceLocation): EditorOutput =
    if loc == SourceLocation.NoSourceLocation || loc.position.isEmpty then
      this
    else
      copy(path = Some(loc.path), line = loc.position.line, column = loc.position.column)

object EditorOutput:
  private def display(v: Any): Option[String] = Option(v).map(nested)

  private def nested(v: Any): String =
    v match
      case null =>
        "null"
      case m: Map[?, ?] =>
        m.map((k, v) => s"${k}: ${nested(v)}").mkString("{", ", ", "}")
      case s: Seq[?] =>
        s.map(nested).mkString("[", ", ", "]")
      case a: Array[?] =>
        nested(a.toSeq)
      case other =>
        other.toString

  /** The error of a failed run, with its location when it has one */
  def error(e: Throwable): EditorOutput =
    val message = UrlRedaction.redact(Option(e.getMessage).getOrElse(e.toString))
    val out     = EditorOutput(kind = "error", message = Some(message))
    e match
      case w: WvletLangException =>
        out.at(w.sourceLocation)
      case _ =>
        out

  def of(result: QueryResult): Option[EditorOutput] =
    result match
      case t: TableRows =>
        val rows = t.positionalRows.getOrElse(t.rows.map(_.values.toIndexedSeq))
        Some(
          EditorOutput(
            kind = "table",
            columns =
              t.schema
                .fields
                .map(f => EditorColumn(f.name.name, f.dataType.typeDescription, f.isNumeric))
                .toList,
            rows = rows.map(_.map(display).toList).toList,
            rowCount = t.rowCountText,
            truncated = t.isTruncated
          )
        )
      case s: TestSuccess =>
        Some(EditorOutput(kind = "test", passed = true, message = Some(s.msg)).at(s.loc))
      case f: TestFailure =>
        Some(EditorOutput(kind = "test", message = Some(f.msg)).at(f.loc))
      case w: WarningResult =>
        Some(EditorOutput(kind = "warning", message = Some(w.msg)).at(w.loc))
      case e: ErrorResult =>
        Some(error(e.e))
      case _ =>
        None

end EditorOutput
