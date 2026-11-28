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
package wvlet.lang.ui.playground

/**
  * A bundled example: a notebook page of text and query cells, or a plain query file. The title is
  * the first heading of the first text cell (for a plain file, its first comment line), and the
  * description is the paragraph after it.
  *
  * @param path
  *   the file path under `src/main/wvlet/Examples`, e.g. `01_tutorial/05_aggregation.wv`
  */
case class Example(
    path: String,
    category: String,
    title: String,
    description: String,
    text: String
):
  def mode: InputMode =
    if path.endsWith(".sql") then
      InputMode.SQL
    else
      InputMode.Wvlet

/** Examples of one category, in file order */
case class ExampleCategory(id: String, label: String, examples: Seq[Example])

/** The example library of the playground: tutorial pages to read top to bottom, and run */
object Examples:

  // Folder name (without the order prefix) -> category label
  private val categoryLabels = Map(
    "tutorial"  -> "Tutorial",
    "pipelines" -> "Pipelines & Testing",
    "sql"       -> "Coming from SQL"
  )

  /**
    * Pages that replaced the one-query examples, so links to those (`#example=04_joins/01_join.wv`)
    * still open where their query went. A file path takes precedence over its folder.
    */
  private[playground] val movedTo = Map(
    "01_basics"                          -> "01_tutorial/01_getting_started.wv",
    "01_basics/08_inline_values.wv"      -> "01_tutorial/02_inline_data.wv",
    "01_basics/09_val_table.wv"          -> "01_tutorial/02_inline_data.wv",
    "02_columns"                         -> "01_tutorial/03_columns.wv",
    "03_aggregation"                     -> "01_tutorial/05_aggregation.wv",
    "04_joins"                           -> "01_tutorial/06_joins.wv",
    "05_set_operations"                  -> "01_tutorial/07_set_operations.wv",
    "06_queries"                         -> "01_tutorial/09_composing_queries.wv",
    "06_queries/04_val_constants.wv"     -> "01_tutorial/02_inline_data.wv",
    "07_window"                          -> "01_tutorial/08_window_functions.wv",
    "08_expressions"                     -> "01_tutorial/04_expressions.wv",
    "08_expressions/04_cast.wv"          -> "01_tutorial/02_inline_data.wv",
    "08_expressions/07_structs.wv"       -> "01_tutorial/10_nested_data.wv",
    "08_expressions/08_arrays.wv"        -> "01_tutorial/10_nested_data.wv",
    "08_expressions/09_lambda.wv"        -> "01_tutorial/10_nested_data.wv",
    "08_expressions/10_unnest.wv"        -> "01_tutorial/10_nested_data.wv",
    "09_functions"                       -> "01_tutorial/11_functions.wv",
    "09_functions/05_date_grouping.wv"   -> "01_tutorial/05_aggregation.wv",
    "09_functions/06_statistics.wv"      -> "01_tutorial/05_aggregation.wv",
    "09_functions/07_conditional_agg.wv" -> "01_tutorial/05_aggregation.wv",
    "10_tpch"                            -> "01_tutorial/14_sales_analysis.wv",
    "11_sql"                             -> "03_sql/01_sql_to_wvlet.sql",
    "12_dbt_models"                      -> "02_pipelines/01_models.wv",
    "12_dbt_models/05_data_tests.wv"     -> "02_pipelines/02_testing.wv",
    "13_testing"                         -> "02_pipelines/02_testing.wv",
    // Renumbered when the dates and times page, then the strings page, went before them
    "01_tutorial/12_sales_analysis.wv"  -> "01_tutorial/14_sales_analysis.wv",
    "01_tutorial/13_sales_analysis.wv"  -> "01_tutorial/14_sales_analysis.wv",
    "01_tutorial/12_dates_and_times.wv" -> "01_tutorial/13_dates_and_times.wv"
  )

  lazy val all: Seq[Example] = SampleQuery.allFiles.toSeq.map((path, text) => parse(path, text))

  lazy val categories: Seq[ExampleCategory] = all
    .groupBy(_.category)
    .toSeq
    .sortBy(_._1)
    .map { (folder, examples) =>
      ExampleCategory(folder, categoryLabel(folder), examples.sortBy(_.path))
    }

  /** The example shown on first visit */
  def default: Example = all.find(_.path == "01_tutorial/01_getting_started.wv").getOrElse(all.head)

  /** The example at a path, or the page that replaced a removed example */
  def find(path: String): Option[Example] =
    def byPath(p: String) = all.find(_.path == p)
    byPath(path).orElse {
      val folder = path.split('/').headOption.getOrElse("")
      movedTo.get(path).orElse(movedTo.get(folder)).flatMap(byPath)
    }

  def categoryLabel(folder: String): String =
    val name = folder.dropWhile(c => c.isDigit || c == '_')
    categoryLabels.getOrElse(name, name.replace('_', ' ').capitalize)

  /** Parse the title and description of an example */
  def parse(path: String, text: String): Example =
    val folder   = path.split('/').dropRight(1).headOption.getOrElse("")
    val fileName = path
      .split('/')
      .last
      .replaceAll("\\.(wv|sql)$", "")
      .dropWhile(c => c.isDigit || c == '_')
    // A plain file reads as a text cell of `## title` and its description, then the query
    val intro = NotebookText
      .parse(text)
      .find(_.kind == CellKind.Markdown)
      .map(_.text.split("\n").toList)
      .getOrElse(Nil)
    val (heading, rest) =
      intro.span(l => !l.startsWith("#")) match
        case (_, h :: tail) =>
          (Some(h.dropWhile(_ == '#').trim), tail)
        case _ =>
          (None, Nil)
    val desc  = rest.dropWhile(_.trim.isEmpty).takeWhile(_.trim.nonEmpty).mkString(" ")
    val title = heading.filter(_.nonEmpty).getOrElse(fileName.replace('_', ' '))
    Example(path, folder, title.stripPrefix("SQL: "), desc.replace("`", "").replace("**", ""), text)

end Examples
