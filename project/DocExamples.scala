import sbt.*

/** The queries of the docs site as Scala code */
object DocExamples:
  /**
    * Generate a Scala object holding every ```wvlet code fence of the given files and folders, so a
    * Scala.js test can check them without file access
    */
  def generate(rootDir: File, paths: Seq[String]): String =
    val fence                      = """^(\s*)```wvlet\b\s*(.*)$""".r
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
    val files = paths
      .map(rootDir / _)
      .flatMap(d => ((d ** "*.md") +++ (d ** "*.mdx")).get())
      .sortBy(_.getPath)
    val examples = files.flatMap { f =>
      val path  = f.relativeTo(rootDir).get.getPath.replace("\\", "/")
      val lines = IO.readLines(f).toIndexedSeq
      lines
        .zipWithIndex
        .collect { case (fence(indent, info), i) =>
          val mode = info.trim.split("\\s+").find(Set("run", "skip").contains).getOrElse("parse")
          val body = lines
            .drop(i + 1)
            .takeWhile(!_.trim.startsWith("```"))
            .map(l =>
              if l.startsWith(indent) then
                l.drop(indent.length)
              else
                l
            )
          s"    DocExample(${literal(path)}, ${i + 1}, ${literal(mode)}, ${literal(
              body.mkString("\n")
            )})"
        }
    }
    s"""|package wvlet.lang.ui.docs
        |
        |/**
        |  * A ```wvlet block of the docs: its file, 1-origin fence line, mode (run, parse, or skip),
        |  * and code
        |  */
        |case class DocExample(file: String, line: Int, mode: String, code: String)
        |
        |object DocExamples:
        |  val all: Seq[DocExample] = Seq(
        |${examples.mkString(",\n")}
        |  )
        |""".stripMargin

  end generate

end DocExamples
