package wvlet.lang.dbt

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.compiler.parser.WvletToken
import wvlet.uni.log.LogSupport

import scala.collection.immutable.ListMap
import scala.collection.mutable

/**
  * Something the import couldn't convert (`todo`), or a change of meaning the user should know
  * about (a note)
  *
  * @param file
  *   the output file it concerns
  * @param source
  *   the dbt file and line it comes from, e.g. `models/orders.sql:3`
  */
case class DbtImportIssue(file: String, source: String, message: String, todo: Boolean)

/**
  * The result of converting a dbt project: the files to write, relative to the output folder, and
  * what could not be converted
  */
case class DbtImportResult(
    projectName: String,
    files: ListMap[String, String],
    issues: List[DbtImportIssue],
    models: Int,
    seeds: Int,
    tests: Int
):
  def todos: List[DbtImportIssue] = issues.filter(_.todo)
  def notes: List[DbtImportIssue] = issues.filterNot(_.todo)

  /** A short summary for the terminal */
  def summary(outDir: String): String =
    val b = StringBuilder()
    b ++=
      s"Converted dbt project ${projectName} to ${outDir}: ${models} models, ${seeds} seeds, ${tests} data tests\n"
    if todos.nonEmpty then
      b ++= s"${todos.size} TODO(s) need a manual fix:\n"
      todos.foreach(t => b ++= s"  ${t.file} (${t.source}): ${t.message}\n")
      b ++=
        s"Guide for rewriting them in Wvlet (for you or an AI agent): wvlet skill show ${DbtImporter
            .skillGuide}\n"
    if notes.nonEmpty then
      b ++= s"${notes.size} note(s) on changes of meaning\n"
    b ++= s"See ${outDir}/${DbtImporter.reportFile}"
    b.result()

end DbtImportResult

/**
  * Converts a dbt project into a folder of Wvlet models: `wvlet import dbt`. Model SQL is rendered
  * with the Jinja subset of [[DbtJinja]] and converted with [[WvletGenerator]]; `schema.yml` data
  * tests become `test` assertions. Whatever can't be converted is kept as a commented-out TODO and
  * listed in the report, never dropped. See design/dbt-import.md.
  */
object DbtImporter extends LogSupport:

  val reportFile = "dbt-import-report.md"

  /** The bundled skill reference that guides an agent through the TODOs */
  val skillGuide = "dbt-migration"

  /** Seeds with more rows than this are copied as CSV files instead of inlined as values */
  val maxInlineSeedRows = 1000

  /** Read a dbt project folder and convert it */
  def importProject(projectDir: String): DbtImportResult =
    val dir = projectDir.stripSuffix("/")
    if !SourceIO.existsFile(s"${dir}/dbt_project.yml") then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"${dir} has no dbt_project.yml: give the folder of a dbt project")
    convert(readProjectFiles(dir))

  /** The files of a dbt project the import reads, by path relative to the project folder */
  def readProjectFiles(dir: String): ListMap[String, String] =
    val projectYml = SourceIO.readAsString(s"${dir}/dbt_project.yml")
    val conf       = asMap(DbtYaml.parse(projectYml, "dbt_project.yml"))
    val roots      = resourceKinds.flatMap((key, default) => projectPaths(conf, key, default))
    val files      = mutable.ListBuffer[(String, String)]()
    files += "dbt_project.yml" -> projectYml
    def walk(rel: String, depth: Int): Unit =
      val full = s"${dir}/${rel}"
      if depth < 32 && SourceIO.isDirectory(full) then
        SourceIO
          .listFiles(full)
          .map(SourceIO.fileName)
          .sorted
          .foreach { name =>
            if !name.startsWith(".") then
              walk(s"${rel}/${name}", depth + 1)
          }
      else if SourceIO.existsFile(full) && isProjectFile(rel) then
        files += rel -> SourceIO.readAsString(full)
    roots.distinct.foreach(r => walk(r, 0))
    ListMap.from(files)

  private val resourceKinds = List(
    "model-paths" -> "models",
    "seed-paths"  -> "seeds",
    "test-paths"  -> "tests",
    "macro-paths" -> "macros"
  )

  private def projectPaths(conf: ListMap[String, Any], key: String, default: String): List[String] =
    conf.get(key) match
      case Some(l: List[?]) =>
        l.map(_.toString.stripPrefix("./").stripSuffix("/"))
      case _ =>
        List(default)

  private def isProjectFile(path: String): Boolean =
    val p = path.toLowerCase
    p.endsWith(".sql") || p.endsWith(".yml") || p.endsWith(".yaml") || p.endsWith(".csv") ||
    p.endsWith(".py")

  /**
    * Write the converted files into `outDir`, which must be empty or missing unless `force` is set
    */
  def write(result: DbtImportResult, outDir: String, force: Boolean): Unit =
    val dir = outDir.stripSuffix("/")
    if SourceIO.existsFile(dir) && SourceIO.listFiles(dir).nonEmpty && !force then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${dir} is not empty: choose a new folder, or add --force to overwrite its files"
        )
    result.files.foreach((path, content) => SourceIO.writeString(s"${dir}/${path}", content))

  /** Convert the files of a dbt project (paths relative to the project folder) */
  def convert(files: ListMap[String, String]): DbtImportResult = Conversion(files).run()

  private def asMap(v: Any): ListMap[String, Any] =
    v match
      case m: ListMap[?, ?] =>
        m.asInstanceOf[ListMap[String, Any]]
      case _ =>
        ListMap.empty

  private def asList(v: Any): List[Any] =
    v match
      case l: List[?] =>
        l
      case null =>
        Nil
      case other =>
        List(other)

  private def baseName(path: String): String = path
    .split("/")
    .last
    .replaceAll("\\.(sql|csv|py)$", "")

  private val identifier = "[A-Za-z_][A-Za-z0-9_]*"

  /** A column or relation name as Wvlet writes it, backquoted unless it is a plain name */
  private[dbt] def ident(name: String): String =
    if name.matches(identifier) &&
      !WvletToken.keywords.exists(k => k.isReservedKeyword && k.str == name.toLowerCase)
    then
      name
    else
      s"`${name.replace("`", "``")}`"

  private def qualified(name: String): String = name.split("\\.").map(ident).mkString(".")

  private def stringLiteral(s: String): String = s"'${s.replace("'", "''")}'"

  private def commentOut(text: String): String = text
    .split("\n", -1)
    .map(l =>
      if l.isEmpty then
        "--"
      else
        s"-- ${l}"
    )
    .mkString("\n")

  private def indent(text: String): String = text
    .split("\n", -1)
    .map(l =>
      if l.isEmpty then
        l
      else
        s"  ${l}"
    )
    .mkString("\n")

  /** Model configs `wvlet import dbt` translates; other configs become notes */
  private val translatedConfigs = Set("materialized", "schema", "alias", "enabled", "column_types")

  /** Configs with no effect on the result, which the import drops without a note */
  private val ignoredConfigs = Set("tags", "docs", "meta", "persist_docs", "description", "group")

  private case class Source(name: String, table: String, relation: String)

  private case class ModelSpec(name: String, path: String, sql: String)

  private case class ColumnTest(
      relation: String,
      relationLabel: String,
      column: Option[String],
      test: Any,
      source: String
  )

  private class Conversion(input: ListMap[String, String]):
    private val issues = mutable.ListBuffer[DbtImportIssue]()
    private val out    = mutable.LinkedHashMap[String, String]()

    private def todo(file: String, source: String, msg: String): Unit =
      issues += DbtImportIssue(file, source, msg, todo = true)

    private def note(file: String, source: String, msg: String): Unit =
      issues += DbtImportIssue(file, source, msg, todo = false)

    private val project = asMap(
      DbtYaml.parse(input.getOrElse("dbt_project.yml", ""), "dbt_project.yml")
    )

    private val projectName = Option(project.getOrElse("name", null))
      .map(_.toString)
      .getOrElse("dbt")

    private def paths(key: String, default: String): List[String] = projectPaths(
      project,
      key,
      default
    )

    private val modelPaths = paths("model-paths", "models")
    private val seedPaths  = paths("seed-paths", "seeds")
    private val testPaths  = paths("test-paths", "tests")
    private val macroPaths = paths("macro-paths", "macros")

    private def under(roots: List[String], path: String): Option[String] = roots.find(r =>
      path.startsWith(s"${r}/")
    )

    private def filesUnder(roots: List[String], ext: String*): List[(String, String)] = input
      .toList
      .filter((p, _) => under(roots, p).isDefined && ext.exists(e => p.toLowerCase.endsWith(e)))

    // dbt_project.yml vars: global ones, and ones scoped to this project
    private val vars: Map[String, Any] =
      val all = asMap(project.getOrElse("vars", null))
      all.filterNot(_._1 == projectName) ++ asMap(all.getOrElse(projectName, null))

    private val propertyFiles: List[(String, ListMap[String, Any])] = filesUnder(
      modelPaths ++ seedPaths,
      ".yml",
      ".yaml"
    ).flatMap { (path, text) =>
      try
        Some(path -> asMap(DbtYaml.parse(text, path)))
      catch
        case e: Exception =>
          todo(path, path, s"can't read this YAML file: ${e.getMessage}")
          None
    }

    private def properties(kind: String): List[(String, ListMap[String, Any])] = propertyFiles
      .flatMap { (path, props) =>
        asList(props.getOrElse(kind, null)).map(m => path -> asMap(m))
      }

    private val sources: List[Source] = properties("sources").flatMap { (_, s) =>
      val name     = s.getOrElse("name", "").toString
      val schema   = Option(s.getOrElse("schema", null)).map(_.toString).getOrElse(name)
      val database = Option(s.getOrElse("database", null)).map(_.toString)
      asList(s.getOrElse("tables", null)).map { t =>
        val tm         = asMap(t)
        val table      = tm.getOrElse("name", "").toString
        val identifier = Option(tm.getOrElse("identifier", null)).map(_.toString).getOrElse(table)
        Source(name, table, (database.toList ++ List(schema, identifier)).mkString("."))
      }
    }

    private val models: List[ModelSpec] = filesUnder(modelPaths, ".sql", ".py").map { (p, sql) =>
      ModelSpec(baseName(p), p, sql)
    }

    private val seedFiles: List[(String, String)] = filesUnder(seedPaths, ".csv")

    private val modelNames = models.map(_.name).toSet
    private val seedNames  = seedFiles.map((p, _) => baseName(p)).toSet

    // Relations a test or model may read in the output: filled as models and seeds convert
    private val defined  = mutable.Set[String]()
    private val disabled = mutable.Set[String]()

    private def outputPath(kind: String, name: String): String = s"${kind}/${name}.wv"

    /** The config tree of dbt_project.yml for a resource kind, applied along the file's folders */
    private def projectConfig(kind: String, rootRelPath: List[String]): ListMap[String, Any] =
      val root   = asMap(project.getOrElse(kind, null))
      var node   = asMap(root.getOrElse(projectName, null))
      var config = ListMap.from(
        root.collect {
          case (k, v) if k.startsWith("+") =>
            k.stripPrefix("+") -> v
        }
      )
      def take(n: ListMap[String, Any]): Unit = n.foreach { (k, v) =>
        if k.startsWith("+") then
          config = config.updated(k.stripPrefix("+"), v)
        else if !v.isInstanceOf[ListMap[?, ?]] then
          config = config.updated(k, v)
      }
      take(node)
      rootRelPath.foreach { seg =>
        node = asMap(node.getOrElse(seg, null))
        take(node)
      }
      config

    private def folderPath(roots: List[String], path: String, name: String): List[String] =
      val root = under(roots, path).getOrElse("")
      path.stripPrefix(s"${root}/").split("/").dropRight(1).toList :+ name

    private def propertyConfig(kind: String, name: String): ListMap[String, Any] = properties(kind)
      .find(_._2.getOrElse("name", null) == name)
      .map(p => asMap(p._2.getOrElse("config", null)))
      .getOrElse(ListMap.empty)

    private val rootEnv: DbtJinja.Env =
      val env = DbtJinja.Env(None)
      env.set(
        "ref",
        DbtFunction(
          "ref",
          (args, kwargs, line) =>
            val (pkg, name) =
              args match
                case List(n) =>
                  (None, n.toString)
                case List(p, n) =>
                  (Some(p.toString), n.toString)
                case _ =>
                  throw DbtUnsupportedException("`ref()` with these arguments", line)
            if pkg.exists(_ != projectName) then
              throw DbtUnsupportedException(
                s"`ref('${pkg.get}', '${name}')` of another package",
                line
              )
            if kwargs.nonEmpty then
              throw DbtUnsupportedException(
                s"`ref('${name}', ${kwargs.keys.mkString(", ")}=...)`",
                line
              )
            if !modelNames.contains(name) && !seedNames.contains(name) then
              throw DbtUnsupportedException(
                s"`ref('${name}')`: no model or seed named ${name}",
                line
              )
            DbtRelation(ident(name))
        )
      )
      env.set(
        "source",
        DbtFunction(
          "source",
          (args, _, line) =>
            args match
              case List(s, t) =>
                sources.find(x => x.name == s.toString && x.table == t.toString) match
                  case Some(src) =>
                    DbtRelation(qualified(src.relation))
                  case None =>
                    throw DbtUnsupportedException(
                      s"`source('${s}', '${t}')`: no such source in a .yml file",
                      line
                    )
              case _ =>
                throw DbtUnsupportedException("`source()` with these arguments", line)
        )
      )
      env.set(
        "var",
        DbtFunction(
          "var",
          (args, _, line) =>
            val name = args.headOption.map(_.toString).getOrElse("")
            vars.get(name) match
              case Some(v) =>
                v
              case None if args.size > 1 =>
                args(1)
              case None =>
                throw DbtUnsupportedException(
                  s"`var('${name}')` with no value in dbt_project.yml",
                  line
                )
        )
      )
      env.set("is_incremental", DbtFunction("is_incremental", (_, _, _) => false))
      env.set("this", DbtUnavailable("`this` outside an `is_incremental()` block"))
      filesUnder(macroPaths, ".sql").foreach { (path, text) =>
        try
          DbtJinja.render(DbtJinja.parse(text), env)
        catch
          case e: DbtUnsupportedException =>
            note(path, s"${path}:${e.line}", s"macros in this file are unavailable: ${e.construct}")
          case scala.util.control.NonFatal(e) =>
            note(path, path, s"macros in this file are unavailable: ${e}")
      }
      env

    end rootEnv

    private def convertSql(sql: String): Either[String, String] =
      try
        val plan    = ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql))
        val printed = WvletGenerator().print(plan).trim
        if printed.isEmpty then
          Left("the SQL has no query")
        else
          Right(printed)
      catch
        case e: Exception =>
          Left(
            s"the SQL doesn't parse: ${Option(e.getMessage)
                .getOrElse(e.toString)
                .linesIterator
                .nextOption()
                .getOrElse("")}"
          )

    /** Check that a generated Wvlet file parses, so a converter bug shows as a TODO */
    private def parses(wv: String): Either[String, Unit] =
      try
        ParserPhase.parseOnly(CompilationUnit.fromWvletString(wv))
        Right(())
      catch
        case e: Exception =>
          Left(
            s"the converted Wvlet doesn't parse: ${Option(e.getMessage)
                .getOrElse("")
                .linesIterator
                .nextOption()
                .getOrElse("")}"
          )

    private def header(kind: String, path: String): String =
      s"-- Converted from dbt ${kind} ${path} by wvlet import dbt"

    private def todoFile(
        kind: String,
        path: String,
        original: String,
        reason: String,
        target: Option[String] = None
    ): String =
      val reads   = readsOf(original)
      val context =
        List(
          Some(s"-- TODO(dbt): ${reason}"),
          target.map(t => s"-- Rewrite as: ${t.replace("\n", "\n--   ")} = { ... }"),
          Option.when(reads.nonEmpty)(s"-- Reads: ${reads.mkString(", ")}"),
          Some(s"-- Guide: wvlet skill show ${skillGuide}")
        ).flatten
      s"""${header(kind, path)}
         |${context.mkString("\n")}
         |-- The original dbt code:
         |${commentOut(original.stripTrailing())}
         |""".stripMargin

    private val refPattern    = """ref\(\s*['"]([^'"]+)['"]\s*\)""".r
    private val sourcePattern = """source\(\s*['"]([^'"]+)['"]\s*,\s*['"]([^'"]+)['"]\s*\)""".r

    /** The Wvlet names of the models, seeds, and sources a dbt file references */
    private def readsOf(code: String): List[String] =
      val refs = refPattern
        .findAllMatchIn(code)
        .map(_.group(1))
        .filter(n => modelNames.contains(n) || seedNames.contains(n))
        .map(ident)
      val sourceNames = sourcePattern
        .findAllMatchIn(code)
        .flatMap(m => sources.find(x => x.name == m.group(1) && x.table == m.group(2)))
        .map(src => qualified(src.relation))
      (refs ++ sourceNames).toList.distinct

    /**
      * The `model <name> [extends <key>] with { ... }` line of a model, and the key declaration a
      * `unique_key` of an incremental model becomes
      */
    private def modelDefinition(
        name: String,
        config: collection.Map[String, Any],
        modelNote: mutable.ListBuffer[String]
    ): (Option[String], String) =
      val materialized = config.get("materialized").map(_.toString).getOrElse("view")
      val withConfig   = List.newBuilder[String]
      val mapped       =
        materialized match
          case "view" | "table" | "incremental" =>
            Some(materialized)
          case "ephemeral" =>
            None
          case "materialized_view" =>
            modelNote += "materialized_view is built as a table"
            Some("table")
          case other =>
            modelNote += s"materialized '${other}' is built as a table"
            Some("table")
      mapped.foreach(x => withConfig += s"materialized: '${x}'")
      config
        .get("schema")
        .foreach { s =>
          withConfig += s"schema: ${stringLiteral(s.toString)}"
          modelNote +=
            s"schema '${s}' is used as given; dbt's default generate_schema_name prefixes it with the target schema"
        }
      config.get("alias").foreach(a => withConfig += s"alias: ${stringLiteral(a.toString)}")
      val keyColumns =
        config.get("unique_key") match
          case Some(k) if mapped.contains("incremental") =>
            asList(k).map(_.toString.trim)
          case _ =>
            Nil
      val keyType =
        Option.when(keyColumns.nonEmpty && keyColumns.forall(_.matches(identifier))) {
          val columns = keyColumns.map(c => s"  ${ident(c)}: any primary key").mkString("\n")
          s"type ${ident(s"${name}_key")} = {\n${columns}\n}"
        }
      if keyColumns.nonEmpty && keyType.isEmpty then
        modelNote +=
          s"unique_key ${keyColumns.mkString(", ")} is not a list of columns, so it isn't converted"
      val dropped = config
        .keys
        .filterNot(k =>
          translatedConfigs(k) || ignoredConfigs(k) || (k == "unique_key" && keyType.isDefined)
        )
      if dropped.nonEmpty then
        val hint =
          if dropped.exists(k => k == "unique_key" || k == "incremental_strategy") then
            " (Wvlet incremental models apply only changed rows without them)"
          else
            ""
        modelNote += s"configs not converted: ${dropped.mkString(", ")}${hint}"
      val extendsText = keyType.map(_ => s" extends ${ident(s"${name}_key")}").getOrElse("")
      val configText  =
        withConfig.result() match
          case Nil =>
            ""
          case l =>
            s" with { ${l.mkString(", ")} }"
      (keyType, s"model ${ident(name)}${extendsText}${configText}")

    end modelDefinition

    private def convertModel(m: ModelSpec): Unit =
      val file = outputPath("models", m.name)
      if m.path.endsWith(".py") then
        todo(file, m.path, "Python models are not supported")
        out(file) = todoFile("model", m.path, m.sql, "Python models are not supported")
        return
      val configs   = mutable.LinkedHashMap[String, Any]()
      val modelNote = mutable.ListBuffer[String]()
      val env       = rootEnv.child
      env.set(
        "config",
        DbtFunction(
          "config",
          (args, kwargs, line) =>
            if args.nonEmpty then
              throw DbtUnsupportedException("`config()` with positional arguments", line)
            configs ++= kwargs
            ""
        )
      )
      val rendered =
        try
          Right(
            DbtJinja.render(
              DbtJinja.parse(m.sql),
              env,
              line =>
                modelNote +=
                  s"rendered the `{% if %}` at line ${line} with `is_incremental()` false: Wvlet incremental models need no filter"
            )
          )
        catch
          case e: DbtUnsupportedException =>
            Left(s"line ${e.line}: ${e.construct} is not supported")
          case scala.util.control.NonFatal(e) =>
            Left(s"rendering failed: ${e}")
      val config =
        projectConfig("models", folderPath(modelPaths, m.path, m.name)) ++
          propertyConfig("models", m.name) ++ configs
      if config.get("enabled").contains(false) then
        note(file, m.path, "the model is disabled (enabled: false), so it isn't converted")
        disabled += ident(m.name)
        return
      val (keyType, definition) = modelDefinition(m.name, config, modelNote)
      val target                = keyType.fold(definition)(t => s"${t}\n\n${definition}")
      rendered.flatMap(convertSql) match
        case Left(reason) =>
          todo(file, m.path, reason)
          out(file) = todoFile("model", m.path, m.sql, reason, Some(target))
        case Right(body) =>
          val text =
            s"""${header("model", m.path)}
               |${keyType.map(t => s"${t}\n\n").getOrElse("")}${definition} = {
               |${indent(body)}
               |}
               |""".stripMargin
          parses(text) match
            case Left(reason) =>
              todo(file, m.path, reason)
              out(file) = todoFile("model", m.path, m.sql, reason, Some(target))
            case Right(_) =>
              out(file) = text
              defined += ident(m.name)
              modelNote.foreach(n => note(file, m.path, n))
      end match

    end convertModel

    private def parseCsv(text: String): List[List[String]] =
      val rows             = List.newBuilder[List[String]]
      val row              = mutable.ListBuffer[String]()
      val field            = StringBuilder()
      var i                = 0
      var quote            = false
      def endField(): Unit =
        row += field.result()
        field.clear()
      def endRow(): Unit =
        endField()
        if !(row.size == 1 && row.head.isEmpty) then
          rows += row.toList
        row.clear()
      while i < text.length do
        val c = text.charAt(i)
        if quote then
          if c == '"' then
            if i + 1 < text.length && text.charAt(i + 1) == '"' then
              field += '"'
              i += 1
            else
              quote = false
          else
            field += c
        else
          c match
            case '"' =>
              quote = true
            case ',' =>
              endField()
            case '\r' =>
            case '\n' =>
              endRow()
            case _ =>
              field += c
        i += 1
      if field.nonEmpty || row.nonEmpty then
        endRow()
      rows.result()

    end parseCsv

    private enum SeedType:
      case IntT,
        DoubleT,
        BoolT,
        DateT,
        TimestampT,
        StringT

    private def inferType(values: List[String]): SeedType =
      val vs = values.filter(_.nonEmpty)
      if vs.isEmpty then
        SeedType.StringT
      else if vs.forall(_.matches("-?[0-9]{1,18}")) then
        SeedType.IntT
      else if vs.forall(_.matches("-?([0-9]+\\.?[0-9]*|\\.[0-9]+)([eE][-+]?[0-9]+)?")) then
        SeedType.DoubleT
      else if vs.forall(v => v.equalsIgnoreCase("true") || v.equalsIgnoreCase("false")) then
        SeedType.BoolT
      else if vs.forall(_.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}")) then
        SeedType.DateT
      else if vs.forall(
          _.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}(:[0-9]{2}(\\.[0-9]+)?)?")
        )
      then
        SeedType.TimestampT
      else
        SeedType.StringT

    private def castType(sqlType: String): Option[String] =
      val t = sqlType.trim.toLowerCase
      t match
        case "varchar" | "text" | "string" | "char" =>
          Some("string")
        case "int" | "integer" | "int4" | "smallint" =>
          Some("int")
        case "bigint" | "int8" | "long" =>
          Some("long")
        case "double" | "float" | "float8" | "real" | "double precision" =>
          Some("double")
        case "boolean" | "bool" =>
          Some("boolean")
        case "date" =>
          Some("date")
        case "timestamp" =>
          Some("timestamp")
        case _ if t.matches("(decimal|numeric)\\s*\\(\\s*[0-9]+\\s*,\\s*[0-9]+\\s*\\)") =>
          Some(t.replace("numeric", "decimal").replaceAll("\\s", ""))
        case _ =>
          None

    private def convertSeed(path: String, text: String): Unit =
      val name   = baseName(path)
      val file   = outputPath("seeds", name)
      val config =
        projectConfig("seeds", folderPath(seedPaths, path, name)) ++ propertyConfig("seeds", name)
      if config.get("enabled").contains(false) then
        note(file, path, "the seed is disabled (enabled: false), so it isn't converted")
        return
      val rows = parseCsv(text)
      rows match
        case Nil | List(_) =>
          todo(file, path, "the seed has no rows")
          out(file) = todoFile("seed", path, text, "the seed has no rows")
        case columns :: data =>
          val columnTypes = asMap(config.getOrElse("column_types", null))
          val withConfig  = List.newBuilder[String]
          withConfig += "materialized: 'table'"
          config.get("schema").foreach(s => withConfig += s"schema: ${stringLiteral(s.toString)}")
          config.get("alias").foreach(a => withConfig += s"alias: ${stringLiteral(a.toString)}")
          val modelHead = s"model ${ident(name)} with { ${withConfig.result().mkString(", ")} } = {"
          val body      =
            if data.size > maxInlineSeedRows then
              val csvPath = s"seeds/${name}.csv"
              out(csvPath) = text
              note(file, path, s"the seed has ${data.size} rows, so it is read from ${csvPath}")
              s"  from ${stringLiteral(csvPath)}"
            else
              val types = columns
                .indices
                .map { i =>
                  val declared = columnTypes.get(columns(i)).map(_.toString)
                  declared.flatMap(castType) match
                    case Some(t) =>
                      Right(t)
                    case None =>
                      declared.foreach { d =>
                        note(
                          file,
                          path,
                          s"column_types ${columns(i)}: ${d} is not converted; the type is inferred"
                        )
                      }
                      Left(inferType(data.map(_.lift(i).getOrElse(""))))
                }
              def literal(v: String, t: Either[SeedType, String]): String =
                if v.isEmpty then
                  "null"
                else
                  t match
                    case Right(cast) =>
                      s"${stringLiteral(v)}::${cast}"
                    case Left(SeedType.IntT) =>
                      v.toLong.toString
                    case Left(SeedType.DoubleT) =>
                      s"${stringLiteral(v)}::double"
                    case Left(SeedType.BoolT) =>
                      v.toLowerCase
                    case Left(SeedType.DateT) =>
                      s"${stringLiteral(v)}::date"
                    case Left(SeedType.TimestampT) =>
                      s"${stringLiteral(v)}::timestamp"
                    case Left(SeedType.StringT) =>
                      stringLiteral(v)
              val values = data
                .map { r =>
                  columns
                    .indices
                    .map(i => literal(r.lift(i).getOrElse(""), types(i)))
                    .mkString("[", ", ", "]")
                }
                .mkString(",\n    ")
              s"""  from [
                 |    ${values}
                 |  ] as ${ident(name)}(${columns.map(ident).mkString(", ")})""".stripMargin
          out(file) =
            s"""${header("seed", path)}
               |${modelHead}
               |${body}
               |}
               |""".stripMargin
          defined += ident(name)
      end match

    end convertSeed

    private def testName(t: Any): String =
      t match
        case s: String =>
          s
        case m: ListMap[?, ?] if m.size == 1 =>
          m.head._1.toString
        case m: ListMap[?, ?] =>
          asMap(m).getOrElse("test_name", asMap(m).keys.headOption.getOrElse("?")).toString
        case other =>
          String.valueOf(other)

    private def testArgs(t: Any): ListMap[String, Any] =
      t match
        case m: ListMap[?, ?] if m.size == 1 =>
          val args = asMap(m.head._2)
          // dbt 1.10+ nests arguments under `arguments:`
          args.removed("arguments").removed("config") ++ asMap(args.getOrElse("arguments", null))
        case _ =>
          ListMap.empty

    private def testConfig(t: Any): ListMap[String, Any] =
      t match
        case m: ListMap[?, ?] if m.size == 1 =>
          asMap(asMap(m.head._2).getOrElse("config", null))
        case _ =>
          ListMap.empty

    /**
      * A Wvlet query returning a generic test's failing rows, or the reason it can't be converted
      */
    private def testQuery(ct: ColumnTest): Either[String, String] =
      val name   = testName(ct.test)
      val args   = testArgs(ct.test)
      val column = args.get("column_name").map(_.toString).orElse(ct.column)
      val rel    = ct.relation
      def col    = column.map(ident)
      if testConfig(ct.test).contains("where") then
        Left(s"${name}: the `where` config is not supported")
      else
        name match
          case "unique" if col.isDefined =>
            Right(s"""from ${rel}
                 |where ${col.get} is not null
                 |group by ${col.get}
                 |agg _.count as n
                 |where n > 1""".stripMargin)
          case "not_null" if col.isDefined =>
            Right(s"""from ${rel}
                     |where ${col.get} is null""".stripMargin)
          case "accepted_values" if col.isDefined =>
            val quote  = !args.get("quote").contains(false)
            val values = asList(args.getOrElse("values", null)).map { v =>
              if quote then
                stringLiteral(DbtJinja.str(v))
              else
                DbtJinja.str(v)
            }
            if values.isEmpty then
              Left("accepted_values without values")
            else
              Right(
                s"""from ${rel}
                   |where ${col.get} is not null and ${col.get} not in (${values.mkString(", ")})"""
                  .stripMargin
              )
          case "relationships" if col.isDefined =>
            val to    = args.get("to").map(_.toString)
            val field = args.get("field").map(_.toString)
            (to, field) match
              case (Some(toExpr), Some(f)) =>
                try
                  val parent = DbtJinja.eval(
                    DbtJinja.parse(s"{{ ${toExpr} }}") match
                      case List(DbtJinja.Output(e, _)) =>
                        e
                      case _ =>
                        throw DbtUnsupportedException(toExpr, 1)
                    ,
                    rootEnv,
                    1
                  )
                  val parentName = DbtJinja.str(parent)
                  if !defined.contains(parentName) &&
                    !sources.exists(s => qualified(s.relation) == parentName)
                  then
                    Left(s"relationships: ${parentName} wasn't converted")
                  else
                    Right(
                      s"""from ${rel} as child
                         |left join ${parentName} as parent on child.${col.get} = parent.${ident(f)}
                         |where child.${col.get} is not null and parent.${ident(f)} is null"""
                        .stripMargin
                    )
                catch
                  case e: DbtUnsupportedException =>
                    Left(s"relationships to ${toExpr}: ${e.construct} is not supported")
              case _ =>
                Left("relationships without `to` and `field`")
            end match
          case other =>
            Left(s"the ${other} test is not supported")
      end if

    end testQuery

    private def collectTests(): List[ColumnTest] =
      def testsOf(m: ListMap[String, Any]): List[Any] =
        asList(m.getOrElse("data_tests", null)) ++ asList(m.getOrElse("tests", null))
      val modelTests = properties("models").flatMap { (path, m) =>
        val name = m.getOrElse("name", "").toString
        val rel  = ident(name)
        testsOf(m).map(t => ColumnTest(rel, name, None, t, path)) ++
          asList(m.getOrElse("columns", null)).flatMap { c =>
            val cm  = asMap(c)
            val col = cm.getOrElse("name", "").toString
            testsOf(cm).map(t => ColumnTest(rel, name, Some(col), t, path))
          }
      }
      val sourceTests = properties("sources").flatMap { (path, s) =>
        val sourceName = s.getOrElse("name", "").toString
        asList(s.getOrElse("tables", null)).flatMap { t =>
          val tm    = asMap(t)
          val table = tm.getOrElse("name", "").toString
          sources
            .find(x => x.name == sourceName && x.table == table)
            .toList
            .flatMap { src =>
              val rel = qualified(src.relation)
              testsOf(tm).map(x => ColumnTest(rel, s"${sourceName}.${table}", None, x, path)) ++
                asList(tm.getOrElse("columns", null)).flatMap { c =>
                  val cm = asMap(c)
                  testsOf(cm).map(x =>
                    ColumnTest(
                      rel,
                      s"${sourceName}.${table}",
                      Some(cm.getOrElse("name", "").toString),
                      x,
                      path
                    )
                  )
                }
            }
        }
      }
      modelTests ++ sourceTests

    end collectTests

    private var testCount = 0

    private def convertGenericTests(): Unit =
      val sourceRelations = sources.map(s => qualified(s.relation)).toSet
      collectTests()
        .groupBy(_.relationLabel)
        .toList
        .sortBy(_._1)
        .foreach { (label, tests) =>
          val file = outputPath("tests", label.replace('.', '_'))
          val b    = StringBuilder()
          b ++= s"-- Data tests of ${label}, converted from dbt by wvlet import dbt\n"
          b ++= "-- Each query returns the rows that fail the test, as dbt's test SQL does\n"
          tests.foreach { ct =>
            val name    = testName(ct.test)
            val column  = testArgs(ct.test).get("column_name").map(_.toString).orElse(ct.column)
            val title   = s"${name}${column.map(c => s"(${c})").getOrElse("")}"
            val enabled = !testConfig(ct.test).get("enabled").contains(false)
            if !enabled || disabled.contains(ct.relation) then
              note(
                file,
                ct.source,
                s"${label}: the ${title} test is disabled, so it isn't converted"
              )
            else if !defined.contains(ct.relation) && !sourceRelations.contains(ct.relation) then
              b ++= s"\n-- TODO(dbt): ${title} on ${label}: the model wasn't converted\n"
              todo(file, ct.source, s"${title} on ${label}: the model wasn't converted")
            else
              testQuery(ct) match
                case Right(q) =>
                  b ++= s"\n-- dbt test: ${title}\n${q}\ntest _.size should be 0\n"
                  testCount += 1
                  testConfig(ct.test)
                    .get("severity")
                    .foreach { s =>
                      if s.toString.toLowerCase == "warn" then
                        note(
                          file,
                          ct.source,
                          s"${label}: ${title} has severity warn, but a failing Wvlet test fails the run"
                        )
                    }
                case Left(reason) =>
                  b ++= s"\n-- TODO(dbt): ${title} on ${label}: ${reason}\n"
                  todo(file, ct.source, s"${title} on ${label}: ${reason}")
          }
          out(file) = b.result()
        }

    end convertGenericTests

    private def convertSingularTests(): Unit = filesUnder(testPaths, ".sql").foreach {
      (path, sql) =>
        val name = baseName(path)
        val file =
          if out.contains(outputPath("tests", name)) then
            outputPath("tests", s"${name}_singular")
          else
            outputPath("tests", name)
        val rendered =
          try
            val env = rootEnv.child
            // Test configs such as severity don't change the query
            env.set("config", DbtFunction("config", (_, _, _) => ""))
            Right(DbtJinja.render(DbtJinja.parse(sql), env))
          catch
            case e: DbtUnsupportedException =>
              Left(s"line ${e.line}: ${e.construct} is not supported")
            case scala.util.control.NonFatal(e) =>
              Left(s"rendering failed: ${e}")
        rendered.flatMap(convertSql) match
          case Right(query) =>
            val text =
              s"""${header("test", path)}
                 |-- The query returns the rows that fail the test
                 |${query}
                 |test _.size should be 0
                 |""".stripMargin
            parses(text) match
              case Right(_) =>
                out(file) = text
                testCount += 1
              case Left(reason) =>
                todo(file, path, reason)
                out(file) = todoFile("test", path, sql, reason)
          case Left(reason) =>
            todo(file, path, reason)
            out(file) = todoFile("test", path, sql, reason)
    }

    private def report(models: Int, seeds: Int): String =
      val b = StringBuilder()
      b ++= s"# dbt import report: ${projectName}\n\n"
      b ++= "Converted by `wvlet import dbt`.\n\n"
      b ++= "| | Converted | TODO |\n|---|---|---|\n"
      def count(prefix: String) = issues.count(i => i.todo && i.file.startsWith(prefix))
      b ++= s"| Models | ${models} | ${count("models/")} |\n"
      b ++= s"| Seeds | ${seeds} | ${count("seeds/")} |\n"
      b ++= s"| Data tests | ${testCount} | ${count("tests/")} |\n\n"
      b ++= "## TODO\n\n"
      if issues.exists(_.todo) then
        b ++=
          "Each item is kept as a `TODO(dbt)` comment in its file. A model left as a TODO isn't defined, so models that read it fail to compile until it is rewritten.\n\n"
        issues.filter(_.todo).foreach(i => b ++= s"- `${i.file}` (`${i.source}`): ${i.message}\n")
      else
        b ++= "Nothing: every model, seed, and data test was converted.\n"
      b ++= "\n## Notes\n\n"
      if issues.exists(!_.todo) then
        issues
          .filterNot(_.todo)
          .foreach(i => b ++= s"- `${i.file}` (`${i.source}`): ${i.message}\n")
      else
        b ++= "None.\n"
      b ++= "\n## Next steps\n\n"
      if issues.exists(_.todo) then
        b ++=
          s"- Resolve the TODOs, for example with an AI agent: `wvlet skill show ${skillGuide}` prints the guide for rewriting each TODO in Wvlet and checking the result. Each TODO file names the model definition to write and the relations it reads.\n"
      b ++=
        "- Build the models: `wvlet build -w <this folder>`. The wvlet engine has no views, so it inlines `view` models into the models that read them; `-t duckdb` creates real views.\n"
      b ++=
        "- Run the data tests of a model: `wvlet run -w <this folder> -f tests/<model>.wv`. Like any `wvlet run`, the tests read models from their sources, not the built tables.\n"
      b.result()

    end report

    def run(): DbtImportResult =
      if !input.contains("dbt_project.yml") then
        throw StatusCode.INVALID_ARGUMENT.newException("dbt_project.yml is missing")
      out("dbt_project.wv") =
        s"""-- The ${projectName} dbt project, converted by wvlet import dbt.
           |-- Models are in models/, seeds in seeds/, and data tests in tests/.
           |-- See ${reportFile} for what needs a manual fix.
           |""".stripMargin
      seedFiles.foreach((p, t) => convertSeed(p, t))
      val seedCount = defined.size
      models.foreach(convertModel)
      val modelCount = defined.size - seedCount
      convertGenericTests()
      convertSingularTests()
      out(reportFile) = report(modelCount, seedCount)
      DbtImportResult(
        projectName,
        ListMap.from(out),
        issues.toList,
        modelCount,
        seedCount,
        testCount
      )

  end Conversion

end DbtImporter
