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

import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.editor.EditorApi.*
import wvlet.lang.catalog.Catalog
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.lsp.CompletionProvider
import wvlet.lang.compiler.lsp.HoverProvider
import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

/**
  * Compile errors, completion, hover, and catalog listings for the editors of one session.
  *
  * Completion and hover compile partial text into the compiler they are given, and a session's
  * compiler is not thread-safe, so they use a compiler of their own, made by `newCompiler` the way
  * the session's is. Before each call it takes the session's current catalog and schema, so a `use`
  * statement run in the session applies here too. Calls are serialized on that compiler.
  *
  * @param newCompiler
  *   makes a compiler with the session's catalogs and source folders
  * @param currentContext
  *   the session's current catalog and schema
  */
class SessionLanguageService(newCompiler: () => Compiler, currentContext: () => (Catalog, String))
    extends LogSupport:
  private lazy val compiler: Compiler = newCompiler()

  private def withCompiler[A](body: Compiler => A): A = synchronized {
    val c                 = compiler
    val (catalog, schema) = currentContext()
    if !(c.getDefaultCatalog eq catalog) then
      c.setDefaultCatalog(catalog)
    if c.getDefaultSchema != schema then
      c.setDefaultSchema(schema)
    body(c)
  }

  /** The first compile error of `text`, if any */
  def check(text: String): EditorCheck =
    if text.trim.isEmpty then
      EditorCheck()
    else
      withCompiler { c =>
        val unit = CompilationUnit.fromWvletString(text)
        try
          c.compileSingleUnit(contextUnit = unit)
          EditorCheck(unit.lastError.map(SessionLanguageService.diagnosticOf).toSeq)
        catch
          case NonFatal(e) =>
            EditorCheck(Seq(SessionLanguageService.diagnosticOf(e)))
        finally
          c.releaseUnit(unit)
      }

  /** Completion candidates at a 0-origin offset, best first */
  def complete(text: String, offset: Int): EditorCompletions = withCompiler { c =>
    try
      EditorCompletions(
        CompletionProvider
          .complete(text, offset, c)
          .map(i => EditorCompletion(i.label, i.kind, i.detail))
      )
    catch
      case NonFatal(e) =>
        debug(e)
        EditorCompletions()
  }

  /** The tooltip at a 0-origin offset, or an empty hover */
  def hover(text: String, offset: Int): EditorHover = withCompiler { c =>
    try
      HoverProvider
        .hover(text, offset, c)
        .map(h => EditorHover(h.content, h.startLine, h.startColumn, h.endLine, h.endColumn))
        .getOrElse(EditorHover())
    catch
      case NonFatal(e) =>
        debug(e)
        EditorHover()
  }

  /** The schemas of the current catalog and the tables of `schema` (default: the current one) */
  def listCatalog(schema: Option[String]): CatalogListing =
    val (catalog, currentSchema) = currentContext()
    val target                   = schema.filter(_.nonEmpty).getOrElse(currentSchema)
    try
      val schemas = catalog.listSchemaNames.sorted
      val tables  = catalog.listTables(target).sortBy(_.name)
      CatalogListing(
        catalog = catalog.catalogName,
        currentSchema = currentSchema,
        schema = target,
        schemas = schemas.take(SessionLanguageService.MaxSchemas),
        tables = tables
          .take(SessionLanguageService.MaxTables)
          .map(t =>
            CatalogTable(
              t.name,
              t.columns.map(col => CatalogColumn(col.name, col.dataType.typeDescription))
            )
          ),
        truncated =
          tables.size > SessionLanguageService.MaxTables ||
            schemas.size > SessionLanguageService.MaxSchemas
      )
    catch
      case NonFatal(e) =>
        CatalogListing(
          catalog = catalog.catalogName,
          currentSchema = currentSchema,
          schema = target,
          error = Some(Option(e.getMessage).getOrElse(e.getClass.getSimpleName))
        )

  end listCatalog

end SessionLanguageService

object SessionLanguageService:
  /** Tables and schemas listed at most, so a large warehouse doesn't flood the editor */
  val MaxTables: Int  = 2000
  val MaxSchemas: Int = 500

  /** A one-line diagnostic: compiler errors carry the source snippet on later lines */
  def diagnosticOf(e: Throwable): EditorDiagnostic =
    val message = Option(e.getMessage)
      .getOrElse(e.getClass.getSimpleName)
      .linesIterator
      .nextOption()
      .getOrElse("")
    e match
      case w: WvletLangException =>
        val pos = w.sourceLocation.position
        EditorDiagnostic(
          line =
            if pos.isEmpty then
              0
            else
              pos.line
          ,
          column =
            if pos.isEmpty then
              0
            else
              pos.column
          ,
          code = w.statusCode.name,
          message = message
        )
      case other =>
        EditorDiagnostic(0, 0, other.getClass.getSimpleName, message)

end SessionLanguageService
