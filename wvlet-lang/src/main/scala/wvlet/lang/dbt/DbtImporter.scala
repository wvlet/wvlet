package wvlet.lang.dbt

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.WvletProject
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.compiler.VariableValue
import wvlet.lang.compiler.pipeline.SnapshotModel
import wvlet.lang.compiler.transform.ResolveVariables
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.expr.StringLiteral
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.TableRef
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON
import wvlet.uni.log.LogSupport

import scala.collection.immutable.ListMap
import scala.collection.mutable
import scala.util.control.NonFatal
import scala.util.matching.Regex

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
    tests: Int,
    snapshots: Int = 0
):
  def todos: List[DbtImportIssue] = issues.filter(_.todo)
  def notes: List[DbtImportIssue] = issues.filterNot(_.todo)

  /** A short summary for the terminal */
  def summary(outDir: String): String =
    val b       = StringBuilder()
    val history =
      if snapshots == 0 then
        ""
      else
        s"${snapshots} snapshots, "
    b ++=
      s"Converted dbt project ${projectName} to ${outDir}: ${models} models, ${seeds} seeds, ${history}${tests} data tests\n"
    if todos.nonEmpty then
      b ++= s"${todos.size} TODO(s) need a manual fix:\n"
      todos.foreach(t => b ++= s"  ${t.file} (${t.source}): ${t.message}\n")
      b ++=
        s"Guide for rewriting them in Wvlet (for you or an AI agent): wvlet skill show ${DbtImporter
            .skillGuide}\n"
    if notes.nonEmpty then
      b ++= s"${notes.size} note(s) on changes of meaning and on what was left out\n"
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
    if isLink(s"${dir}/dbt_project.yml") then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"${dir}/dbt_project.yml is a symbolic link: replace it with the file")
    val projectYml = SourceIO.readAsString(s"${dir}/dbt_project.yml")
    val conf       = asMap(DbtYaml.parse(projectYml, "dbt_project.yml"))
    val roots      = resourceKinds.flatMap((key, default) => projectPaths(conf, key, default))
    val files      = mutable.ListBuffer[(String, String)]()
    files += "dbt_project.yml" -> projectYml
    def skipsLink(rel: String): Boolean =
      val skips = rel.nonEmpty && isLink(s"${dir}/${rel}")
      if skips then
        warn(s"Skipped ${dir}/${rel}: a symbolic link may lead out of the dbt project")
      skips
    packageFiles
      .filter(f => SourceIO.existsFile(s"${dir}/${f}") && !skipsLink(f))
      .foreach(f => files += f -> SourceIO.readAsString(s"${dir}/${f}"))
    def walk(rel: String, depth: Int): Unit =
      val full = s"${dir}/${rel}"
      if skipsLink(rel) then
        ()
      else if depth < 32 && SourceIO.isDirectory(full) then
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
    // A root of several folders may have a link before its last one
    roots
      .distinct
      .filterNot(r =>
        r.split("[/\\\\]").filter(_.nonEmpty).inits.drop(1).exists(p => skipsLink(p.mkString("/")))
      )
      .foreach(r => walk(r, 0))
    ListMap.from(files)

  end readProjectFiles

  // A platform that can't tell has no links to follow
  private def isLink(path: String): Boolean =
    try
      FileSystem.info(IOPath.parse(path)).isSymbolicLink
    catch
      case NonFatal(_) =>
        false

  private val resourceKinds = List(
    "model-paths"    -> "models",
    "seed-paths"     -> "seeds",
    "test-paths"     -> "tests",
    "macro-paths"    -> "macros",
    "snapshot-paths" -> "snapshots",
    "analysis-paths" -> "analyses"
  )

  private val packageFiles = List("packages.yml", "dependencies.yml")

  private def projectPaths(conf: ListMap[String, Any], key: String, default: String): List[String] =
    conf.get(key) match
      case Some(l: List[?]) =>
        l.map { path =>
          if path.toString.split("[/\\\\]").contains("..") then
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"${key} of dbt_project.yml leads out of the project: ${path}")
          path.toString.stripPrefix("./").stripSuffix("/")
        }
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
    result
      .files
      .foreach { (path, content) =>
        val file = s"${dir}/${path}"
        if path == WvletProject.ManifestFileName && SourceIO.existsFile(file) then
          addVariables(file, content)
        else
          SourceIO.writeString(file, content)
      }

  /**
    * Add the variables of a new `wvlet.json` to the project's own, whose settings and values stay
    */
  private def addVariables(file: String, content: String): Unit =
    def fields(v: JSON.JSONValue): Seq[(String, JSON.JSONValue)] =
      v match
        case JSON.JSONObject(pairs) =>
          pairs
        case _ =>
          Nil
    def varsOf(pairs: Seq[(String, JSON.JSONValue)]) = pairs
      .find(_._1 == "vars")
      .toSeq
      .flatMap(p => fields(p._2))
    val current = fields(JSON.parse(SourceIO.readAsString(file)))
    val own     = varsOf(current)
    val added   = varsOf(fields(JSON.parse(content))).filterNot(v => own.exists(_._1 == v._1))
    if added.nonEmpty then
      val merged = current.filterNot(_._1 == "vars") :+ ("vars" -> JSON.JSONObject(own ++ added))
      SourceIO.writeString(file, JSON.format(JSON.JSONObject(merged)))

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
    if name.matches(identifier) && !NameExpr.isWvletReserved(name) then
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

  /** A query, the project variables it reads, and the dbt variables whose values it has */
  private case class ConvertedQuery(text: String, variables: Set[String], values: List[String])

  // A dbt variable in rendered SQL: its name and its value
  private val varMark = "\u0001([^\u0002]*)\u0002([^\u0003]*)\u0003".r

  // One with the quotes around it
  private val varValue = "('?)\u0001([^\u0002]*)\u0002[^\u0003]*\u0003('?)".r

  // The code before a value. After others, such as `limit` or `date`, only a literal can follow
  private val beforeValue =
    "(?i)([=<>(,+*/-]|\\b(?:and|or|not|then|else|when|between|like|select|where))\\s*$".r

  // Lines inside a string literal must stay as they are
  private def indentCode(text: String): String =
    if text.linesIterator.exists(_.count(_ == '\'') % 2 == 1) then
      text
    else
      indent(text)

  private def indent(text: String): String = text
    .split("\n", -1)
    .map(l =>
      if l.isEmpty then
        l
      else
        s"  ${l}"
    )
    .mkString("\n")

  // What the import reads from a dbt project. It reports every other key it finds, so that a dbt
  // feature it doesn't know is never dropped silently
  private val modelConfigs    = Set("materialized", "schema", "alias", "enabled")
  private val snapshotConfigs = Set(
    "schema",
    "target_schema",
    "alias",
    "enabled",
    "unique_key",
    "strategy",
    "updated_at",
    "check_cols",
    "hard_deletes",
    "invalidate_hard_deletes"
  )

  private val seedConfigs   = Set("schema", "alias", "enabled", "column_types")
  private val testConfigs   = Set("enabled", "severity", "where")
  private val testKeys      = Set("data_tests", "tests")
  private val resourceKeys  = Set("name", "config", "columns") ++ testKeys
  private val sourceKeys    = Set("name", "schema", "database", "tables")
  private val tableKeys     = Set("name", "identifier", "columns") ++ testKeys
  private val propertyKinds = Set("version", "models", "seeds", "sources", "snapshots")

  /** Keys of dbt_project.yml that are read, or that only configure dbt itself */
  private val projectKeys =
    resourceKinds.map(_._1).toSet ++
      Set(
        "name",
        "version",
        "config-version",
        "require-dbt-version",
        "profile",
        "vars",
        "models",
        "seeds",
        "snapshots",
        "docs-paths",
        "asset-paths",
        "target-path",
        "log-path",
        "packages-install-path",
        "clean-targets",
        "flags"
      )

  /** Test configs that dbt also accepts next to the arguments of a test */
  private val testConfigKeys = Set(
    "enabled",
    "severity",
    "where",
    "limit",
    "tags",
    "store_failures",
    "store_failures_as",
    "error_if",
    "warn_if",
    "fail_calc"
  )

  /** The arguments of a generic test that its Wvlet query uses */
  private val testArguments = Set("column_name", "values", "quote", "to", "field")

  private def isEmptyValue(v: Any): Boolean =
    v match
      case null | "" | Nil =>
        true
      case m: ListMap[?, ?] =>
        m.isEmpty
      case _ =>
        false

  private case class Source(name: String, table: String, relation: String)

  private case class ModelSpec(name: String, path: String, sql: String)

  /**
    * A snapshot of a `{% snapshot %}` block or a YAML file, with its dbt code and its query. A file
    * without a block has no query
    */
  private case class SnapshotSpec(name: String, path: String, code: String, sql: Option[String])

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

    private val snapshotPaths = paths("snapshot-paths", "snapshots")
    private val analysisPaths = paths("analysis-paths", "analyses")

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
      (modelPaths ++ seedPaths ++ testPaths ++ macroPaths ++ snapshotPaths ++ analysisPaths)
        .distinct,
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

    private val snapshotBlock =
      """\{%-?\s*snapshot\s+(\w+)\s*-?%\}([\s\S]*?)\{%-?\s*endsnapshot\s*-?%\}""".r

    private val jinjaComment = """\{#[\s\S]*?#\}""".r

    private val disabledConfig = """config\([^)]*\benabled\s*=\s*[Ff]alse\b""".r

    private val snapshots: List[SnapshotSpec] =
      val blocks = filesUnder(snapshotPaths, ".sql").flatMap { (path, sql) =>
        snapshotBlock.findAllMatchIn(jinjaComment.replaceAllIn(sql, "")).toList match
          case Nil =>
            List(SnapshotSpec(baseName(path), path, sql, None))
          case List(m) =>
            List(SnapshotSpec(m.group(1), path, sql, Some(m.group(2))))
          case ms =>
            ms.map(m => SnapshotSpec(m.group(1), path, m.matched, Some(m.group(2))))
      }
      val blockNames = blocks.map(_.name).toSet
      // dbt 1.9+ defines snapshots in YAML, with the relation they read
      val inYaml = properties("snapshots").collect {
        case (path, s) if s.contains("relation") && !blockNames(s.getOrElse("name", "").toString) =>
          val query = s"select * from {{ ${s("relation")} }}"
          SnapshotSpec(s.getOrElse("name", "").toString, path, yamlOf(s), Some(query))
      }
      blocks ++ inYaml

    private val snapshotNames      = snapshots.map(_.name).toSet
    private val convertedSnapshots = mutable.Set[String]()
    // The names that `ref()` read in the last call of render
    private val renderedRefs = mutable.Set[String]()
    // How many times the last rendering read each dbt variable
    private val renderedVars = mutable.LinkedHashMap[String, Int]()
    // The dbt variables that the output reads as var.<name>
    private val projectVars = mutable.Set[String]()
    // With variables in a project, `var.x` can't be a column of a table named var
    private lazy val varIsRelation = input.exists((p, text) =>
      p.toLowerCase.endsWith(".sql") && """(?i)\bvar\s*\.""".r.findFirstIn(text).isDefined
    )

    private val refPattern = """ref\(\s*(?:['"][^'"]+['"]\s*,\s*)?['"]([^'"]+)['"]\s*\)""".r

    private def refsOf(code: String): List[String] =
      refPattern.findAllMatchIn(code).map(_.group(1)).toList

    /** The snapshots, and the models that read one, directly, by macros, or through other models */
    private lazy val historyReaders: Set[String] =
      val refs = models.map { m =>
        render(m.sql, mutable.Map.empty, _ => ())
        m.name -> (renderedRefs.toSet ++ refsOf(m.sql))
      }
      def closure(found: Set[String]): Set[String] =
        val next =
          found ++
            refs.collect {
              case (name, read) if read.exists(found) =>
                name
            }
        if next.size == found.size then
          found
        else
          closure(next)
      closure(snapshotNames)

    // The columns that dbt adds to a snapshot, or a string or comment, whose text stays
    private val historyColumns =
      """(?i)'(?:[^']|'')*'|--[^\n]*|/\*[\s\S]*?\*/|\bdbt_(valid_from|valid_to|scd_id|updated_at|is_deleted)\b"""
        .r

    private val quotedOrComment = """'(?:[^']|'')*'|--[^\n]*|/\*[\s\S]*?\*/""".r
    private val selectsStar     = """(?i)(?:\bselect|\bdistinct|,|\.)\s*\*""".r
    private val validityColumn  = """(?i)\bvalid_(?:from|to)\b""".r

    /**
      * The SQL that [[render]] gave last, or a column of a relation it read, with dbt's names of
      * the validity columns replaced by Wvlet's
      */
    private def withValidityColumns(sql: String, reads: Iterable[String]): Either[String, String] =
      def code = quotedOrComment.replaceAllIn(sql, " ")
      if !reads.exists(historyReaders) then
        Right(sql)
      else
        historyColumns
          .findAllMatchIn(sql)
          .flatMap(m => Option(m.group(1)))
          .map(_.toLowerCase)
          .find(c => c != SnapshotModel.ValidFrom && c != SnapshotModel.ValidTo) match
          case Some(c) =>
            Left(s"a Wvlet snapshot has no column dbt_${c}")
          // The star gives columns of these names too
          case None
              if selectsStar.findFirstIn(code).isDefined &&
                validityColumn.findFirstIn(code).isDefined =>
            Left(
              "the query has a column valid_from or valid_to, which the snapshot it reads now has. List the columns instead of *"
            )
          case None =>
            Right(
              historyColumns.replaceAllIn(
                sql,
                m =>
                  Regex.quoteReplacement(Option(m.group(1)).map(_.toLowerCase).getOrElse(m.matched))
              )
            )

    /** The keys of a YAML map, with nested maps indented, to show in a TODO */
    private def yamlOf(m: ListMap[String, Any]): String = m
      .map {
        case (k, v: ListMap[?, ?]) =>
          s"${k}:\n${indent(yamlOf(asMap(v)))}"
        case (k, v: List[?]) if v.exists(_.isInstanceOf[ListMap[?, ?]]) =>
          val items = v.map {
            case m: ListMap[?, ?] =>
              s"- ${indent(yamlOf(asMap(m))).trim}"
            case x =>
              s"- ${x}"
          }
          s"${k}:\n${indent(items.mkString("\n"))}"
        case (k, v: List[?]) =>
          s"${k}: ${v.mkString("[", ", ", "]")}"
        case (k, v) =>
          s"${k}: ${v}"
      }
      .mkString("\n")

    // Relations a test or model may read in the output: filled as models and seeds convert
    private val defined  = mutable.Set[String]()
    private val disabled = mutable.Set[String]()

    private def outputPath(kind: String, name: String): String =
      if name.exists(c => c == '/' || c == '\\' || Character.isISOControl(c)) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"A name in ${kind} of the dbt project can't name a file: '${name}'")
      s"${kind}/${name}.wv"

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
            renderedRefs += name
            if snapshotNames.contains(name) && !convertedSnapshots(name) then
              throw DbtUnsupportedException(
                s"`ref('${name}')` of a snapshot that isn't converted",
                line
              )
            if !modelNames.contains(name) && !seedNames.contains(name) && !snapshotNames(name) then
              throw DbtUnsupportedException(
                s"`ref('${name}')`: no model, seed, or snapshot named ${name}",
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
            renderedVars(name) = renderedVars.getOrElse(name, 0) + 1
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
        val printed = WvletGenerator(fromSQL = true).print(plan).trim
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

    private val sourcePattern = """source\(\s*['"]([^'"]+)['"]\s*,\s*['"]([^'"]+)['"]\s*\)""".r

    /** The Wvlet names of the models, seeds, and sources a dbt file references */
    private def readsOf(code: String): List[String] =
      val refs = refsOf(code)
        .filter(n => modelNames.contains(n) || seedNames.contains(n) || snapshotNames.contains(n))
        .map(ident)
      val sourceNames = sourcePattern
        .findAllMatchIn(code)
        .flatMap(m => sources.find(x => x.name == m.group(1) && x.table == m.group(2)))
        .map(src => qualified(src.relation))
      (refs ++ sourceNames).distinct

    /** The keys of a dbt property that aren't converted, ignoring the ones without a value */
    private def droppedKeys(props: ListMap[String, Any], converted: Set[String]): List[String] =
      props
        .collect {
          case (k, v) if !converted(k) && !isEmptyValue(v) =>
            k
        }
        .toList

    /** Note the properties of a model, seed, or source table that aren't converted */
    private def noteDroppedProperties(
        file: String,
        path: String,
        label: String,
        props: ListMap[String, Any],
        converted: Set[String]
    ): Unit =
      val ofColumns =
        for
          c   <- asList(props.getOrElse("columns", null)).map(asMap)
          key <- droppedKeys(c, testKeys + "name")
        yield key -> c.getOrElse("name", "").toString
      val dropped =
        droppedKeys(props, converted) ++
          ofColumns
            .map(_._1)
            .distinct
            .map(k => s"${k} of ${ofColumns.filter(_._1 == k).map(_._2).mkString(", ")}")
      if dropped.nonEmpty then
        note(file, path, s"${label}: properties not converted: ${dropped.mkString("; ")}")

    /** Note what the property files say about a model or seed that isn't converted */
    private def noteDroppedPropertiesOf(
        kind: String,
        name: String,
        file: String,
        converted: Set[String] = resourceKeys
    ): Unit = properties(kind)
      .filter(_._2.getOrElse("name", null) == name)
      .foreach((path, p) => noteDroppedProperties(file, path, name, p, converted))

    private def noteDroppedSourceProperties(): Unit = properties("sources").foreach { (path, s) =>
      val name = s.getOrElse("name", "").toString
      noteDroppedProperties(path, path, s"source ${name}", s, sourceKeys)
      asList(s.getOrElse("tables", null)).foreach { t =>
        val table = asMap(t)
        noteDroppedProperties(
          path,
          path,
          s"source ${name}.${table.getOrElse("name", "")}",
          table,
          tableKeys
        )
      }
    }

    /** Note the parts of the project that have no Wvlet counterpart in the output */
    private def noteDroppedResources(): Unit =
      val ymlFile = "dbt_project.yml"
      droppedKeys(project, projectKeys).foreach(k => note(ymlFile, ymlFile, s"not converted: ${k}"))
      propertyFiles.foreach { (path, props) =>
        droppedKeys(props, propertyKinds).foreach { kind =>
          val names = asList(props(kind)).flatMap(x => asMap(x).get("name")).map(_.toString)
          val list  =
            if names.isEmpty then
              ""
            else
              s" (${names.mkString(", ")})"
          note(path, path, s"not converted: ${kind}${list}")
        }
      }
      // Configs under models: and seeds: apply to this project or, by its name, to a package
      List("models", "seeds", "snapshots").foreach { kind =>
        asMap(project.getOrElse(kind, null))
          .keys
          .filterNot(k => k.startsWith("+") || k == projectName)
          .foreach(k => note(ymlFile, ymlFile, s"not converted: ${k} of ${kind}"))
      }
      // Such as the entry of a versioned model, whose files have other names
      List("models" -> modelNames, "seeds" -> seedNames, "snapshots" -> snapshotNames).foreach {
        (kind, defined) =>
          properties(kind).foreach { (path, p) =>
            val name = p.getOrElse("name", "").toString
            if !defined(name) then
              note(path, path, s"not converted: ${name} of ${kind}, which no file defines")
          }
      }
      packageFiles.foreach { path =>
        input
          .get(path)
          .foreach { text =>
            val packages =
              try
                asList(asMap(DbtYaml.parse(text, path)).getOrElse("packages", null)).flatMap(p =>
                  asMap(p).values.headOption.map(_.toString)
                )
              catch
                case scala.util.control.NonFatal(_) =>
                  Nil
            note(
              path,
              path,
              s"packages are not converted${
                  if packages.isEmpty then
                    ""
                  else
                    s": ${packages.mkString(", ")}"
                }"
            )
          }
      }
      filesUnder(analysisPaths, ".sql").foreach((path, _) =>
        note(path, path, "analyses are not converted")
      )

    end noteDroppedResources

    /** Snapshots after those they read, so that `ref()` finds them converted */
    private def snapshotsInOrder: List[SnapshotSpec] =
      def order(rest: List[SnapshotSpec], done: List[SnapshotSpec]): List[SnapshotSpec] =
        val waiting       = rest.map(_.name).toSet
        val (next, later) = rest.partition(s =>
          !refsOf(s.code).exists(n => n != s.name && waiting(n))
        )
        if next.isEmpty then
          done ++ rest
        else
          order(later, done ++ next)
      order(snapshots, Nil)

    private def convertSnapshot(s: SnapshotSpec): Unit =
      val file     = outputPath("snapshots", s.name)
      val configs  = mutable.LinkedHashMap[String, Any]()
      val rendered = s
        .sql
        .toRight("the file has no {% snapshot %} block")
        .flatMap(render(_, configs, _ => ()))
      val refs  = renderedRefs.toSet
      val reads = renderedVars.toList
      // A key without a value is not set
      def isSet(c: (String, Any)) = c._2 != null
      val inProject = projectConfig("snapshots", folderPath(snapshotPaths, s.path, s.name)).filter(
        isSet
      )
      val inProperties = propertyConfig("snapshots", s.name).filter(isSet)
      val config       = inProject ++ inProperties ++ configs.filter(isSet)
      if config.get("enabled").contains(false) ||
        rendered.isLeft && disabledConfig.findFirstIn(s.code).isDefined
      then
        note(file, s.path, "the snapshot is disabled (enabled: false), so it isn't converted")
        disabled += ident(s.name)
        return
      val definition = snapshotDefinition(s.name, config)
      val text       =
        for
          d    <- definition
          body <- rendered.flatMap(
            convertVars(_, reads)(withValidityColumns(_, refs).flatMap(convertSql))
          )
          text = s"${header("snapshot", s.path)}\n${d} = {\n${indentCode(body.text)}\n}\n"
          _ <- parses(text)
        yield (text, body)
      text match
        case Left(reason) =>
          todo(file, s.path, reason)
          out(file) = todoFile("snapshot", s.path, s.code, reason, definition.toOption)
          // The code of a snapshot defined in YAML shows its own configs
          val outside =
            if s.path.endsWith(".sql") then
              inProject ++ inProperties
            else
              inProject
          if outside.nonEmpty then
            note(
              file,
              s.path,
              s"configs from other files: ${yamlOf(outside).linesIterator.mkString(", ")}"
            )
        case Right((t, query)) =>
          out(file) = t
          acceptVars(query, file, s.path)
          defined += ident(s.name)
          convertedSnapshots += s.name
          val dropped = config.keys.filterNot(snapshotConfigs)
          if dropped.nonEmpty then
            note(file, s.path, s"configs not converted: ${dropped.mkString(", ")}")
          if config.get("strategy").contains("check") && config.contains("updated_at") then
            note(file, s.path, "updated_at is not used: versions start at the time of the build")
          config
            .get("schema")
            .filterNot(_ => config.contains("target_schema"))
            .foreach(x => note(file, s.path, schemaNote(x)))
      end match
      // The code of a snapshot defined in YAML already shows its properties
      if s.path.endsWith(".sql") || text.isRight then
        noteDroppedPropertiesOf("snapshots", s.name, file, resourceKeys + "relation")

    end convertSnapshot

    /** The key type and the `model ... with { ... }` line of a snapshot, or why it has none */
    private def snapshotDefinition(
        name: String,
        config: collection.Map[String, Any]
    ): Either[String, String] =
      def isTrue(key: String)  = config.get(key).exists(_.toString.equalsIgnoreCase("true"))
      def isColumn(c: String)  = c.matches(identifier)
      def columns(key: String) = config.get(key).toList.flatMap(asList).map(_.toString.trim)
      def column(c: String)    =
        if ident(c) == c then
          c
        else
          stringLiteral(c)
      // Configs that change the rows or the columns of the history
      val unsupported = List("dbt_valid_to_current", "snapshot_meta_column_names").find(k =>
        config.get(k).exists(!isEmptyValue(_))
      )
      val key     = columns("unique_key")
      val inJinja = config.collectFirst {
        case (k, v) if snapshotConfigs(k) && asList(v).exists(_.toString.contains("{{")) =>
          k
      }
      val changes =
        config.get("strategy").map(_.toString) match
          case Some("timestamp") =>
            columns("updated_at") match
              case List(c) if isColumn(c) =>
                Right(List(s"updated_at: ${column(c)}"))
              case _ =>
                Left("the timestamp strategy needs a column name in updated_at")
          case Some("check") =>
            columns("check_cols") match
              case List("all") =>
                Right(Nil)
              case cs if cs.nonEmpty && cs.forall(isColumn) =>
                Right(List(s"compare: ${cs.map(column).mkString("[", ", ", "]")}"))
              case _ =>
                Left("the check strategy needs column names, or 'all', in check_cols")
          case other =>
            Left(
              s"the snapshot strategy ${other.getOrElse("")} is not supported".replace("  ", " ")
            )
      val deleted =
        config.get("hard_deletes").map(_.toString) match
          case Some("invalidate") =>
            Right(Nil)
          case None if isTrue("invalidate_hard_deletes") =>
            Right(Nil)
          case None | Some("ignore") =>
            Right(List("deleted_rows: 'ignore'"))
          case Some(other) =>
            Left(s"hard_deletes: ${other} is not supported")
      if unsupported.nonEmpty then
        Left(s"the snapshot config ${unsupported.get} is not supported")
      else if inJinja.nonEmpty then
        Left(s"Jinja in the config ${inJinja.get} of a YAML file is not supported")
      else if key.isEmpty || !key.forall(isColumn) then
        Left("the snapshot needs column names in unique_key")
      else
        for
          c <- changes
          d <- deleted
        yield
          val target =
            config
              .get("target_schema")
              .orElse(config.get("schema"))
              .map(x => s"schema: ${stringLiteral(x.toString)}")
              .toList ++ config.get("alias").map(x => s"alias: ${stringLiteral(x.toString)}")
          val configText = ("materialized: 'snapshot'" :: target ++ c ++ d).mkString(", ")
          s"""${keyDeclaration(name, key)}
             |
             |model ${ident(name)} extends ${ident(s"${name}_key")} with { ${configText} }"""
            .stripMargin
      end if

    end snapshotDefinition

    private def schemaNote(schema: Any): String =
      s"schema '${schema}' is used as given; dbt's default generate_schema_name prefixes it with the target schema"

    private def keyDeclaration(name: String, columns: List[String]): String =
      val fields = columns.map(c => s"  ${ident(c)}: any primary key").mkString("\n")
      s"type ${ident(s"${name}_key")} = {\n${fields}\n}"

    /** The text of an output, with the value of a variable marked for [[convertVars]] */
    private def markVars(e: DbtJinja.Expr, value: Any): String =
      val text = DbtJinja.str(value)
      (e, value) match
        case (
              DbtJinja.Call(DbtJinja.Name("var"), DbtJinja.Lit(n: String) :: _, _),
              _: String | _: Long | _: Boolean
            ) if vars.contains(n) && n.matches("[A-Za-z_][A-Za-z0-9_]*") && !varIsRelation =>
          // dbt writes True and False, which Wvlet reads as names
          val written =
            if value.isInstanceOf[Boolean] then
              text.toLowerCase
            else
              text
          s"\u0001${n}\u0002${written}\u0003"
        case _ =>
          text

    private def withVarValues(rendered: String): String = varMark.replaceAllIn(
      rendered,
      m => Regex.quoteReplacement(m.group(2))
    )

    /**
      * Convert a rendered query, which made the `reads` of variables, with each variable that is a
      * whole value of it, such as `limit` in `amount > {{ var('limit') }}`, as `var.<name>`. The
      * query must be the same when their values are put back. Otherwise the values are written
      */
    private def convertVars(rendered: String, reads: List[(String, Int)])(
        convert: String => Either[String, String]
    ): Either[String, ConvertedQuery] =
      val mapped = mutable.Map[String, Int]()
      val query  = varValue.replaceAllIn(
        rendered,
        m =>
          val name     = m.group(2)
          val isString = vars(name).isInstanceOf[String]
          val next     = rendered.substring(m.end).headOption
          if m.group(1).nonEmpty == isString && m.group(3).nonEmpty == isString &&
            !next.exists(c => c.isLetterOrDigit || "_'\"`.(".contains(c)) &&
            beforeValue.findFirstIn(rendered.substring(0, m.start)).isDefined
          then
            mapped(name) = mapped.getOrElse(name, 0) + 1
            s"var.${name}"
          else
            Regex.quoteReplacement(m.matched)
      )
      convert(withVarValues(rendered)).map { values =>
        val withVars =
          if mapped.isEmpty then
            None
          else
            convert(withVarValues(query)).toOption.filter(sameWithValues(_, values))
        val written = reads.collect {
          case (name, n) if withVars.isEmpty || mapped.getOrElse(name, 0) < n =>
            name
        }
        ConvertedQuery(
          withVars.getOrElse(values),
          withVars.map(_ => mapped.keySet.toSet).getOrElse(Set.empty),
          written
        )
      }

    end convertVars

    /** Whether `query`, with the values of its variables, is the query `values` */
    private def sameWithValues(query: String, values: String): Boolean =
      def parse(q: String) = ParserPhase.parseOnly(CompilationUnit.fromWvletString(q))
      // Strings are the same in single and double quotes
      def normalized(p: LogicalPlan) = WvletGenerator().print(
        p.transformUpExpressions { case l: StringLiteral =>
          StringLiteral.fromString(l.unquotedValue, l.span)
        }
      )
      try
        val replaced =
          ResolveVariables.replace(parse(query)) { (name, span) =>
            val value =
              vars(name) match
                case v: Long =>
                  VariableValue.Integer(v)
                case v: Boolean =>
                  VariableValue.Bool(v)
                case v =>
                  VariableValue.Text(v.toString)
            value.toLiteral(span)
          }
        normalized(replaced) == normalized(parse(values))
      catch
        case scala.util.control.NonFatal(_) =>
          false

    /** Declare the variables of a query that was written to `file`, and note the values in it */
    private def acceptVars(q: ConvertedQuery, file: String, path: String): Unit =
      projectVars ++= q.variables
      if q.values.nonEmpty then
        note(
          file,
          path,
          s"the value of var() is written into the query, so `--var` doesn't change it there: ${q
              .values
              .mkString(", ")}"
        )

    /** The SQL of dbt code, with the arguments of its `config()` calls added to `configs` */
    private def render(
        code: String,
        configs: mutable.Map[String, Any],
        onIncremental: Int => Unit
    ): Either[String, String] =
      renderedRefs.clear()
      renderedVars.clear()
      val env = rootEnv.child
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
      try
        Right(DbtJinja.render(DbtJinja.parse(code), env, onIncremental, markVars))
      catch
        case e: DbtUnsupportedException =>
          Left(s"line ${e.line}: ${e.construct} is not supported")
        case scala.util.control.NonFatal(e) =>
          Left(s"rendering failed: ${e}")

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
          modelNote += schemaNote(s)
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
          keyDeclaration(name, keyColumns)
        }
      if keyColumns.nonEmpty && keyType.isEmpty then
        modelNote +=
          s"unique_key ${keyColumns.mkString(", ")} is not a list of columns, so it isn't converted"
      val dropped = config
        .keys
        .filterNot(k => modelConfigs(k) || (k == "unique_key" && keyType.isDefined))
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
      val file        = outputPath("models", m.name)
      val configs     = mutable.LinkedHashMap[String, Any]()
      val configNotes = mutable.ListBuffer[String]()
      val filterNotes = mutable.ListBuffer[String]()
      val rendered    =
        if m.path.endsWith(".py") then
          Left("Python models are not supported")
        else
          render(
            m.sql,
            configs,
            line =>
              filterNotes +=
                s"rendered the `{% if %}` at line ${line} with `is_incremental()` false: Wvlet incremental models need no filter"
          )
      val refs   = renderedRefs.toSet
      val reads  = renderedVars.toList
      val config =
        projectConfig("models", folderPath(modelPaths, m.path, m.name)) ++
          propertyConfig("models", m.name) ++ configs
      if config.get("enabled").contains(false) then
        note(file, m.path, "the model is disabled (enabled: false), so it isn't converted")
        disabled += ident(m.name)
        return
      val (keyType, definition) = modelDefinition(m.name, config, configNotes)
      val target                = keyType.fold(definition)(t => s"${t}\n\n${definition}")
      val plain                 = rendered.map(withVarValues)
      val renamed               = plain.flatMap(withValidityColumns(_, refs))
      if renamed.isRight && renamed != plain then
        filterNotes += "dbt_valid_from and dbt_valid_to are now valid_from and valid_to"
      rendered.flatMap(
        convertVars(_, reads)(withValidityColumns(_, refs).flatMap(convertSql))
      ) match
        case Left(reason) =>
          todo(file, m.path, reason)
          out(file) = todoFile("model", m.path, m.sql, reason, Some(target))
        case Right(body) =>
          val text =
            s"""${header("model", m.path)}
               |${keyType.map(t => s"${t}\n\n").getOrElse("")}${definition} = {
               |${indentCode(body.text)}
               |}
               |""".stripMargin
          parses(text) match
            case Left(reason) =>
              todo(file, m.path, reason)
              out(file) = todoFile("model", m.path, m.sql, reason, Some(target))
            case Right(_) =>
              out(file) = text
              defined += ident(m.name)
              acceptVars(body, file, m.path)
              filterNotes.foreach(n => note(file, m.path, n))
      end match
      configNotes.foreach(n => note(file, m.path, n))
      noteDroppedPropertiesOf("models", m.name, file)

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
          Some(
            t.replace("numeric", "decimal")
              .replaceAll("\\s", "")
              .replace('(', '[')
              .replace(')', ']')
          )
        case _ =>
          None

    private def convertSeed(path: String, text: String): Unit =
      val name   = baseName(path)
      val file   = outputPath("seeds", name)
      val config =
        projectConfig("seeds", folderPath(seedPaths, path, name)) ++ propertyConfig("seeds", name)
      if config.get("enabled").contains(false) then
        note(file, path, "the seed is disabled (enabled: false), so it isn't converted")
        disabled += ident(name)
        return
      val dropped = config.keys.filterNot(seedConfigs)
      if dropped.nonEmpty then
        note(file, path, s"configs not converted: ${dropped.mkString(", ")}")
      noteDroppedPropertiesOf("seeds", name, file)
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
          val seed =
            s"""${header("seed", path)}
               |${modelHead}
               |${body}
               |}
               |""".stripMargin
          parses(seed) match
            case Left(reason) =>
              todo(file, path, reason)
              out(file) = todoFile("seed", path, text, reason)
            case Right(_) =>
              out(file) = seed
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

    /** The keys under the name of a test, or next to its `test_name` */
    private def testKeysOf(t: Any): ListMap[String, Any] =
      t match
        case m: ListMap[?, ?] if m.size == 1 =>
          asMap(m.head._2)
        case m: ListMap[?, ?] =>
          asMap(m).removed("test_name")
        case _ =>
          ListMap.empty

    private def testArgs(t: Any): ListMap[String, Any] =
      val keys = testKeysOf(t)
      // dbt 1.10+ nests arguments under `arguments:`
      keys.removed("arguments").removed("config").filterNot((k, _) => testConfigKeys(k)) ++
        asMap(keys.getOrElse("arguments", null))

    private def testConfig(t: Any): ListMap[String, Any] =
      val keys = testKeysOf(t)
      keys.filter((k, _) => testConfigKeys(k)) ++ asMap(keys.getOrElse("config", null))

    /**
      * A test that `query` returns no rows. A query on a model is a data test by itself. One that
      * only warns, or reads no model, is written as a model of its own, since a build finds the
      * severity and the tests of source tables there
      */
    private def dataTest(
        query: String,
        name: String,
        config: collection.Map[String, Any],
        readsModel: Boolean
    ): String =
      val warns = config.get("severity").exists(_.toString.equalsIgnoreCase("warn"))
      val test  = s"${query}\ntest _.size should be 0"
      if readsModel && !warns then
        test
      else
        val base  = name.replaceAll("[^A-Za-z0-9_]+", "_").stripSuffix("_")
        val names = Iterator(base) ++ Iterator.from(2).map(i => s"${base}_${i}")
        val model = names.map(ident).find(n => !projectNames(n) && testModels.add(n)).get
        val attrs =
          if warns then
            " with { test_severity: 'warn' }"
          else
            ""
        s"model ${model}${attrs} = {\n${indentCode(test)}\n}"

    /** Note the configs of a converted test that its Wvlet query doesn't have */
    private def noteTestConfig(
        file: String,
        path: String,
        test: String,
        config: collection.Map[String, Any]
    ): Unit =
      val dropped = config.keys.filterNot(testConfigs)
      if dropped.nonEmpty then
        note(file, path, s"${test}: configs not converted: ${dropped.mkString(", ")}")

    /**
      * A Wvlet query returning a generic test's failing rows, or the reason it can't be converted
      */
    private def testQuery(ct: ColumnTest): Either[String, String] =
      val name   = testName(ct.test)
      val args   = testArgs(ct.test)
      val column = args
        .get("column_name")
        .map(_.toString)
        .orElse(ct.column)
        .map(withValidityColumns(_, List(ct.relationLabel)))
      val rel = ct.relation
      def col = column.flatMap(_.toOption).map(ident)
      if column.exists(_.isLeft) then
        column.get
      else if testConfig(ct.test).contains("where") then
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
                    withValidityColumns(f, refsOf(toExpr)).map { parentColumn =>
                      val key = ident(parentColumn)
                      s"""from ${rel} as child
                         |left join ${parentName} as parent on child.${col.get} = parent.${key}
                         |where child.${col.get} is not null and parent.${key} is null"""
                        .stripMargin
                    }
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
      val relations  = List("models", "seeds", "snapshots").flatMap(properties)
      val modelTests = relations.flatMap { (path, m) =>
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

    private var testCount  = 0
    private val testModels = mutable.Set.empty[String]
    // The names of all models, also of those that are disabled or left as a TODO
    private lazy val projectNames = (modelNames ++ seedNames ++ snapshotNames).map(ident)

    private def readsModel(query: String): Boolean =
      var found = false
      ParserPhase
        .parseOnly(CompilationUnit.fromWvletString(query))
        .traverse {
          case t: TableRef if projectNames(ident(t.name.fullName)) =>
            found = true
        }
      found

    /** The arguments and configs of a test, as a comment */
    private def original(ct: ColumnTest): String =
      ct.test match
        case m: ListMap[?, ?] if testKeysOf(m).nonEmpty =>
          s"${commentOut(yamlOf(asMap(m)))}\n"
        case _ =>
          ""

    private def convertGenericTests(): Unit =
      val sourceRelations = sources.map(s => qualified(s.relation)).toSet
      collectTests()
        .groupBy(_.relationLabel)
        .toList
        .sortBy(_._1)
        .foreach { (label, tests) =>
          val name = label.map(c =>
            if "./\\".contains(c) || Character.isISOControl(c) then
              '_'
            else
              c
          )
          val file = outputPath("tests", name)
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
              b ++=
                s"\n-- TODO(dbt): ${title} on ${label}: the model wasn't converted\n${original(ct)}"
              todo(file, ct.source, s"${title} on ${label}: the model wasn't converted")
            else
              testQuery(ct) match
                case Right(q) =>
                  val test = dataTest(
                    q,
                    (label :: column.toList ::: List(name)).mkString("_"),
                    testConfig(ct.test),
                    readsModel(q)
                  )
                  b ++= s"\n-- dbt test: ${title}\n${test}\n"
                  testCount += 1
                  noteTestConfig(file, ct.source, s"${label}: ${title}", testConfig(ct.test))
                  val dropped = droppedKeys(testArgs(ct.test), testArguments)
                  if dropped.nonEmpty then
                    note(
                      file,
                      ct.source,
                      s"${label}: ${title}: not converted: ${dropped.mkString(", ")}"
                    )
                case Left(reason) =>
                  b ++= s"\n-- TODO(dbt): ${title} on ${label}: ${reason}\n${original(ct)}"
                  todo(file, ct.source, s"${title} on ${label}: ${reason}")
            end if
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
        val config   = mutable.LinkedHashMap[String, Any]()
        val rendered = render(sql, config, _ => ())
        val refs     = renderedRefs.toSet
        val reads    = renderedVars.toList
        rendered.flatMap(
          convertVars(_, reads)(withValidityColumns(_, refs).flatMap(convertSql))
        ) match
          case _ if config.get("enabled").contains(false) =>
            note(file, path, "the test is disabled (enabled: false), so it isn't converted")
          case Right(_) if config.contains("where") =>
            val reason = "the `where` config is not supported"
            todo(file, path, reason)
            out(file) = todoFile("test", path, sql, reason)
          case Right(query) =>
            val text =
              s"""${header("test", path)}
                 |-- The query returns the rows that fail the test
                 |${dataTest(query.text, name, config, readsModel(query.text))}
                 |""".stripMargin
            parses(text) match
              case Right(_) =>
                out(file) = text
                testCount += 1
                noteTestConfig(file, path, name, config)
                acceptVars(query, file, path)
              case Left(reason) =>
                todo(file, path, reason)
                out(file) = todoFile("test", path, sql, reason)
          case Left(reason) =>
            todo(file, path, reason)
            out(file) = todoFile("test", path, sql, reason)
    }

    /** The `wvlet.json` with the defaults of the variables that the output reads */
    private def manifest: String =
      val lines = vars
        .toList
        .filter((name, _) => projectVars(name))
        .sortBy(_._1)
        .map { (name, value) =>
          val json =
            value match
              case s: String =>
                JSON.JSONString(s).toJSON
              case v =>
                v.toString
          s"    \"${name}\": ${json}"
        }
      s"{\n  \"vars\": {\n${lines.mkString(",\n")}\n  }\n}\n"

    private def place(i: DbtImportIssue): String =
      if i.file == i.source then
        s"`${i.file}`"
      else
        s"`${i.file}` (`${i.source}`)"

    private def report(models: Int, seeds: Int): String =
      val b = StringBuilder()
      b ++= s"# dbt import report: ${projectName}\n\n"
      b ++= "Converted by `wvlet import dbt`.\n\n"
      b ++= "| | Converted | TODO |\n|---|---|---|\n"
      def count(prefix: String) = issues.count(i => i.todo && i.file.startsWith(prefix))
      b ++= s"| Models | ${models} | ${count("models/")} |\n"
      b ++= s"| Seeds | ${seeds} | ${count("seeds/")} |\n"
      b ++= s"| Data tests | ${testCount} | ${count("tests/")} |\n"
      b ++= s"| Snapshots | ${convertedSnapshots.size} | ${count("snapshots/")} |\n\n"
      b ++= "## TODO\n\n"
      if issues.exists(_.todo) then
        b ++=
          "Each item is kept as a `TODO(dbt)` comment in its file. A model left as a TODO isn't defined, so models that read it fail to compile until it is rewritten.\n\n"
        issues.filter(_.todo).foreach(i => b ++= s"- ${place(i)}: ${i.message}\n")
      else
        b ++= "Nothing: every model, seed, snapshot, and data test was converted.\n"
      b ++= "\n## Notes\n\n"
      if issues.exists(!_.todo) then
        issues.filterNot(_.todo).foreach(i => b ++= s"- ${place(i)}: ${i.message}\n")
      else
        b ++= "None.\n"
      b ++= "\n## Next steps\n\n"
      if issues.exists(_.todo) then
        b ++=
          s"- Resolve the TODOs, for example with an AI agent: `wvlet skill show ${skillGuide}` prints the guide for rewriting each TODO in Wvlet and checking the result. Each TODO file names the model definition to write and the relations it reads.\n"
      b ++=
        "- Build the models: `wvlet build -w <this folder>`. The wvlet engine has no views, so it inlines `view` models into the models that read them; `-t duckdb` creates real views.\n"
      if convertedSnapshots.nonEmpty then
        b ++=
          "- Snapshots start with an empty history. To keep the one dbt recorded, copy its tables before the first build, and set a storage folder that isn't disposable: https://wvlet.org/docs/syntax/model-pipelines#dbt-snapshot-history\n"
      b ++=
        "- The build runs the data tests in tests/ on the built rows, and fails when one does. `wvlet build --skip-tests` builds without them.\n"
      b.result()

    end report

    def run(): DbtImportResult =
      if !input.contains("dbt_project.yml") then
        throw StatusCode.INVALID_ARGUMENT.newException("dbt_project.yml is missing")
      out("dbt_project.wv") =
        s"""-- The ${projectName} dbt project, converted by wvlet import dbt.
           |-- Models are in models/, seeds in seeds/, snapshots in snapshots/, and data tests in tests/.
           |-- See ${reportFile} for what needs a manual fix.
           |""".stripMargin
      seedFiles.foreach((p, t) => convertSeed(p, t))
      val seedCount = defined.size
      // First, so that models know which snapshots they can read
      snapshotsInOrder.foreach(convertSnapshot)
      models.foreach(convertModel)
      val modelCount = defined.size - seedCount - convertedSnapshots.size
      convertGenericTests()
      convertSingularTests()
      noteDroppedSourceProperties()
      noteDroppedResources()
      if projectVars.nonEmpty then
        out(WvletProject.ManifestFileName) = manifest
      out(reportFile) = report(modelCount, seedCount)
      DbtImportResult(
        projectName,
        ListMap.from(out),
        issues.toList,
        modelCount,
        seedCount,
        testCount,
        convertedSnapshots.size
      )

    end run

  end Conversion

end DbtImporter
