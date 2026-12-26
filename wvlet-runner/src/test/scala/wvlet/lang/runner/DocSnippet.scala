package wvlet.lang.runner

/**
  * A `wvlet` code fence in a Markdown file that AI agents read.
  *
  * @param file
  *   the Markdown file, relative to the repository root
  * @param line
  *   1-origin line number of the opening fence
  * @param mode
  *   how to check the snippet: `parse` (default), `run`, or `skip`
  */
case class DocSnippet(file: String, line: Int, mode: String, code: String):
  def testName: String = s"${file.replaceAll("/", ":")}:${line}"

object DocSnippet:
  private val fenceOpen = """^\s*```wvlet\b\s*(.*)$""".r

  /**
    * Extract `wvlet` code fences. The info string after `wvlet` selects the check: nothing for a
    * syntax check, `run` to compile and execute the snippet on DuckDB with its `test` assertions,
    * and `skip` for fragments that are not complete statements.
    */
  def extract(file: String, text: String): List[DocSnippet] =
    val lines    = text.linesIterator.toIndexedSeq
    val snippets = List.newBuilder[DocSnippet]
    var i        = 0
    while i < lines.size do
      lines(i) match
        case fenceOpen(info) =>
          val mode  = info.trim.split("\\s+").find(Set("run", "skip").contains).getOrElse("parse")
          val start = i
          i += 1
          val body = Seq.newBuilder[String]
          while i < lines.size && !lines(i).trim.startsWith("```") do
            body += lines(i)
            i += 1
          snippets += DocSnippet(file, start + 1, mode, body.result().mkString("\n"))
        case _ =>
      i += 1
    snippets.result()

end DocSnippet
