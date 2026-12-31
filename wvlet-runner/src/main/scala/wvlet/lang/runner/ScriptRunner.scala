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
package wvlet.lang.runner

import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.compiler.QueryPlacement
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.lsp.CompletionItem
import wvlet.lang.compiler.query.QueryProgressMonitor

/**
  * The last statement the REPL ran and its rendered output, kept for the `clip` commands
  */
case class LastOutput(
    line: String,
    output: String,
    result: QueryResult,
    error: Option[Throwable] = None
):
  def hasError: Boolean = error.isDefined

/**
  * Runs REPL statements one at a time over one session, so `use` and saved tables persist across
  * statements: the JVM's [[WvletScriptRunner]] (JDBC connectors, flows) and the cross-platform
  * [[PlanScriptRunner]] (npm and Native).
  */
trait ScriptRunner extends AutoCloseable:

  /**
    * Compile and run a statement, or the part of it the request selects
    *
    * @param placement
    *   where its queries on the in-process engine must run, over what the session chose with `use
    *   device`
    */
  def runStatement(request: QueryRequest, placement: Option[QueryPlacement] = None)(using
      queryProgressMonitor: QueryProgressMonitor
  ): QueryResult

  /**
    * [[runStatement]] that hands every row of the statement's last query to `sink` while it runs on
    * the in-process engine, returning [[ConsumedRows]] for it. A last query on another engine
    * returns at most the request's `maxRows` as [[TableRows]]
    */
  def runStatementInto(
      request: QueryRequest,
      sink: ResultSink,
      placement: Option[QueryPlacement] = None
  )(using queryProgressMonitor: QueryProgressMonitor): QueryResult

  /**
    * The names and keywords that can be at the offset of a statement being written, the likeliest
    * first. They aren't limited to those that start with the word before the offset
    */
  def complete(statement: String, offset: Int): List[CompletionItem]

  /**
    * Print the query result to stdout, paging results wider than the terminal in interactive mode
    *
    * @param terminalWidth
    *   the number of terminal columns
    */
  def displayOutput(query: String, queryResult: QueryResult, terminalWidth: Int): LastOutput

  /**
    * Render the query result as a box cut to `maxWidth` columns without printing it, e.g., to show
    * it above the input being edited
    */
  def renderOutput(query: String, queryResult: QueryResult, maxWidth: Int): LastOutput

  /** The maximum number of result rows to show */
  def getResultRowLimit: Int

  /** Set the maximum number of result rows to show */
  def setResultRowLimit(limit: Int): Unit

  /** The maximum column width to show */
  def getMaxColWidth: Int

  /** Set the maximum column width to show */
  def setMaxColWidth(size: Int): Unit

  /** The catalog that unqualified table names resolve in */
  def getCurrentCatalog: String

  /** The schema that unqualified table names resolve in */
  def getCurrentSchema: String

end ScriptRunner

/**
  * Shows results as boxes, within the limits that the session has set
  *
  * @param isInteractive
  *   page results wider than the terminal instead of cutting them
  */
trait ResultDisplay(workEnv: WorkEnv, isInteractive: Boolean, rowLimit: Int, colWidth: Int)
    extends ScriptRunner:
  private var resultRowLimit    = rowLimit
  private var resultMaxColWidth = colWidth

  override def getResultRowLimit: Int              = resultRowLimit
  override def setResultRowLimit(limit: Int): Unit = resultRowLimit = limit
  override def getMaxColWidth: Int                 = resultMaxColWidth
  override def setMaxColWidth(size: Int): Unit     = resultMaxColWidth = size

  /** Shows a text with a pager. Returns false when none could be launched */
  protected def showWithPager(text: String): Boolean

  override def displayOutput(
      query: String,
      queryResult: QueryResult,
      terminalWidth: Int
  ): LastOutput =
    outputOf(query, queryResult) {
      val str = queryResult.toPrettyBox(maxColWidth = resultMaxColWidth)
      if !(isInteractive && QueryResultFormat.widthOf(str) > terminalWidth && showWithPager(str))
      then
        val output = boxWithin(terminalWidth, queryResult)
        if output.trim.nonEmpty then
          println(output)
      str
    }

  override def renderOutput(query: String, queryResult: QueryResult, maxWidth: Int): LastOutput =
    outputOf(query, queryResult)(boxWithin(maxWidth, queryResult))

  private def boxWithin(maxWidth: Int, r: QueryResult): String = r.toPrettyBox(
    maxWidth = Some(maxWidth),
    maxColWidth = resultMaxColWidth
  )

  private def outputOf(query: String, r: QueryResult)(show: => String): LastOutput =
    r.getError match
      case None =>
        LastOutput(query, show, r)
      case Some(e) =>
        workEnv.logError(e)
        LastOutput(query, e.getMessage, QueryResult.empty, error = Some(e))

end ResultDisplay
