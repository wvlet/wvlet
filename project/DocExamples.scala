import sbt.*

/** The queries of the docs site as Scala code */
object DocExamples:
  /**
    * Generate a Scala object holding every ```wvlet run code fence of the docs site, so a Scala.js
    * test can run them without file access
    */
  def generate(websiteDir: File, dirs: Seq[String]): String =
    val fence                      = """^(\s*)```wvlet\s+(.*)$""".r
    def literal(s: String): String =
      "\"" +
        s.flatMap {
          case '"' =>
            "\\\""
          case '\\' =>
            "\\\\"
          case '\n' =>
            "\\n"
          case '\r' =>
            ""
          case c =>
            c.toString
        } + "\""
    val files = dirs
      .map(websiteDir / _)
      .flatMap(d => ((d ** "*.md") +++ (d ** "*.mdx")).get())
      .sortBy(_.getPath)
    val examples = files.flatMap { f =>
      val path  = f.relativeTo(websiteDir).get.getPath.replace("\\", "/")
      val lines = IO.readLines(f).toIndexedSeq
      lines
        .zipWithIndex
        .collect {
          case (fence(indent, info), i) if info.trim.split("\\s+").contains("run") =>
            val body = lines
              .drop(i + 1)
              .takeWhile(!_.trim.startsWith("```"))
              .map(l =>
                if l.startsWith(indent) then
                  l.drop(indent.length)
                else
                  l
              )
            s"    DocExample(${literal(path)}, ${i + 1}, ${literal(body.mkString("\n"))})"
        }
    }
    s"""|package wvlet.lang.ui.docs
        |
        |/** A ```wvlet run block of the docs site: its file, 1-origin fence line, and code */
        |case class DocExample(file: String, line: Int, code: String)
        |
        |object DocExamples:
        |  val all: Seq[DocExample] = Seq(
        |${examples.mkString(",\n")}
        |  )
        |""".stripMargin

  end generate

end DocExamples
