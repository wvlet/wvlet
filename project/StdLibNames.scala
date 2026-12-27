import sbt.*

/** The names that each file of the standard library defines, known without parsing it */
object StdLibNames:
  // `StdLibNamesTest` compares the names with those that the parser finds
  private val definition =
    """^(def|flow|model|table|trait|type|val)\s+(?:`([^`]+)`|([A-Za-z_][A-Za-z0-9_]*))""".r

  private def definitionsIn(file: File): Seq[(String, String)] = IO
    .readLines(file)
    .flatMap(line =>
      definition
        .findFirstMatchIn(line)
        .map(m => m.group(1) -> Option(m.group(2)).getOrElse(m.group(3)))
    )

  /** Write `StdLibNames.scala`, next to the sources of the library itself */
  def generate(libDir: File, targetDir: File): File =
    val files = (libDir ** "*.wv")
      .get()
      .map(f => f.relativeTo(libDir).get.getPath.replace("\\", "/") -> definitionsIn(f))
      .sortBy(_._1)
    // One text per file: a long list of constants is slow to compile, and to load
    val names  = files.map((f, ds) => s"""    "${f}" -> "${ds.map(_._2).distinct.mkString(" ")}"""")
    val models = files.collect {
      case (f, ds) if ds.exists(_._1 == "model") =>
        s""""${f}""""
    }
    val target = targetDir / "StdLibNames.scala"
    IO.write(
      target,
      s"""package wvlet.lang.stdlib
         |
         |/** The names that each file of [[StdLib]] defines at its top level */
         |object StdLibNames:
         |  /** The names of a file, with spaces between them */
         |  def namesOfFiles: List[(String, String)] = List(
         |${names.mkString(",\n")}
         |  )
         |
         |  /** The files that define a model */
         |  val filesWithModels: Set[String] = Set(${models.mkString(", ")})
         |end StdLibNames
         |""".stripMargin
    )
    target

end StdLibNames
