package wvlet.lang.compiler

import wvlet.lang.api.LinePosition
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.StatusCode
import wvlet.lang.api.SyntaxError
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.typer.ColumnNotFound
import wvlet.lang.compiler.typer.DuplicateTypeDefinition
import wvlet.lang.compiler.typer.TyperError
import wvlet.lang.model.plan.AliasedRelation
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.ModelDef
import wvlet.lang.model.plan.PackageDef
import wvlet.lang.model.plan.SelectAsAlias
import wvlet.lang.model.plan.TableRef

import scala.util.control.NonFatal

/**
  * What a check of the `.wv` files of a folder found. Every path is relative to the folder
  *
  * @param files
  *   the `.wv` files that were checked
  * @param unknownTables
  *   the tables that neither a file nor a catalog defines, so their columns weren't checked
  * @param brokenSqlFiles
  *   the `.sql` files with a syntax error, which aren't part of the check
  * @param skippedFolders
  *   the folders with `.wv` files that aren't part of the project in the folder
  */
case class FolderCheck(
    files: List[String],
    problems: List[FolderCheck.Problem],
    unknownTables: List[FolderCheck.UnknownTable],
    brokenSqlFiles: List[String],
    skippedFolders: List[String]
):
  def errors: List[FolderCheck.Problem]   = problems.filterNot(_.isWarning)
  def warnings: List[FolderCheck.Problem] = problems.filter(_.isWarning)

/**
  * Checks all `.wv` files of a folder as one project, and reports the errors of every file. It only
  * compiles: no query runs
  */
object FolderCheck:

  /**
    * @param location
    *   the place of the mistake, whose file name is the path relative to the folder
    * @param causes
    *   definitions that the statement uses and that have errors of their own, which may be the only
    *   reason for this one
    */
  case class Problem(
      file: String,
      statusCode: StatusCode,
      error: SyntaxError,
      isWarning: Boolean,
      causes: List[BrokenDefinition]
  ):
    def location: SourceLocation = error.location

  /** A definition that other statements can't use, since its own text has an error */
  case class BrokenDefinition(name: String, file: String)

  /**
    * @param places
    *   the references to the table, as `<file>:<line>`
    * @param cause
    *   the definition with an error that the table probably is
    */
  case class UnknownTable(name: String, places: List[String], cause: Option[BrokenDefinition])

  // Each round finds the errors behind the first one of a statement that stopped the typer
  private[compiler] val MaxRounds = 50

  /**
    * @param newCompiler
    *   makes a compiler without source folders, whose options have
    *   [[CompilerOptions.checksAllUnits]]
    * @param schemaFiles
    *   files that define the tables of a connector, which aren't queries
    */
  def check(folder: String, schemaFiles: Seq[String], newCompiler: () => Compiler): FolderCheck =
    val listed  = CheckedFolder.list(folder)
    val ignored = schemaFiles.map(SourceIO.absolutePath).toSet
    val files   =
      if ignored.isEmpty then
        listed.files
      else
        listed.files.filterNot((f, _) => ignored.contains(SourceIO.absolutePath(f.path)))
    FolderChecker(files, newCompiler).run().copy(skippedFolders = listed.skipped)

end FolderCheck

/** The source files below a folder, with their paths relative to it */
private case class CheckedFolder(files: List[(VirtualFile, String)], skipped: List[String])

private object CheckedFolder:
  /**
    * Every source file below the folder. Folders that no command reads as a part of the project are
    * only named when they hold a `.wv` file
    */
  def list(root: String): CheckedFolder =
    val files   = List.newBuilder[(VirtualFile, String)]
    val skipped = List.newBuilder[String]

    def isSkipped(f: VirtualFile): Boolean =
      SourceIO.ignoredFolders.contains(f.name) || WvletProject.isRoot(f.path)

    def holdsWvletFile(f: VirtualFile, level: Int): Boolean =
      level < SourceIO.maxScanDepth && {
        val (folders, files) = f.listFiles.partition(_.isDirectory)
        files.exists(_.isWv) ||
        folders.exists(d => !SourceIO.isToolFolder(d.name) && holdsWvletFile(d, level + 1))
      }

    def visit(folder: VirtualFile, prefix: String, level: Int): Unit = folder
      .listFiles
      .foreach { f =>
        val path = s"${prefix}${f.name}"
        if !f.isDirectory then
          if f.isSourceFile then
            files += f -> path
        else if !SourceIO.isToolFolder(f.name) && level + 1 < SourceIO.maxScanDepth then
          if !isSkipped(f) then
            visit(f, s"${path}/", level + 1)
          else if holdsWvletFile(f, level + 1) then
            skipped += path
      }

    visit(LocalFile(root), "", 0)
    CheckedFolder(files.result().sortBy(_._1), skipped.result().sorted)

  end list

end CheckedFolder

private class FolderChecker(files: List[(VirtualFile, String)], newCompiler: () => Compiler):
  import FolderCheck.*

  private val relativePaths: Map[String, String] = files.map((f, path) => f.path -> path).toMap

  private val problems       = List.newBuilder[Problem]
  private val brokenSqlFiles = List.newBuilder[String]
  private val unknownTables  = List.newBuilder[(String, String, Option[BrokenDefinition])]

  // The models of each cycle that was reported
  private val cycles = scala.collection.mutable.Set.empty[Set[String]]

  // The definitions that were left out for their errors, by their names in lower case
  private var broken = Map.empty[String, BrokenDefinition]

  def run(): FolderCheck =
    // A statement that stopped the typer hides the errors of the others in its file, so it is left
    // out, and the files that failed are checked again
    @annotation.tailrec
    def loop(texts: List[VirtualFile], isChecked: String => Boolean, round: Int): Unit =
      val compiler = newCompiler()
      val units    = texts.map { f =>
        val unit = CompilationUnit(SourceFile.fromFile(f))
        unit.keepsIntactStatements = true
        unit
      }
      val result = compiler.compileInternal(
        compiler.compilationUnitsInSourcePaths ++ units,
        contextUnit = None
      )
      if round == 0 then
        units.foreach(u => addBroken(u, intactText(u)))
        units.filter(_.isWv).foreach(reportSyntaxErrors)
        units.filter(u => u.isSQL && u.syntaxErrors.nonEmpty).foreach(brokenSqlFiles += pathOf(_))
      val open   = units.filter(u => u.isWv && isChecked(u.relativeFilePath))
      val models = ModelReads(units)
      open.foreach(report(_, units, models, result.context))
      if round == 0 then
        reportDuplicates(compiler.global)

      val byPath   = units.map(u => u.relativeFilePath -> u).toMap
      val failures =
        open
          .flatMap(u => u.lastError.map(placeOf(_, u, units)))
          .distinct
          .flatMap(at => byPath.get(at.path).flatMap(u => statementAt(u, at).map(u -> _)))
          .groupMap(_._1)(_._2)
      if failures.nonEmpty && round + 1 < MaxRounds then
        val failed  = open.filter(_.isFailed)
        val reached = UnitNames.reachedFrom(failed, units)
        val next    = units
          .filter(reached.contains)
          .map { u =>
            failures.get(u) match
              case Some(statements) =>
                val rest = blank(u.sourceFile.getContentAsString, statements.distinct)
                addBroken(u, rest)
                LoadedFile(u.sourceFile.file, rest)
              case None =>
                u.sourceFile.file
          }
        loop(next, failed.map(_.relativeFilePath).toSet.contains, round + 1)

    end loop

    // Read once, as each round compiles the files again
    val (texts, unreadable) = files
      .map(_._1)
      .partitionMap { f =>
        try
          Left(LoadedFile(f, f.contentString))
        catch
          case NonFatal(e) =>
            Right(f -> e)
      }
    unreadable.foreach { (f, e) =>
      if f.isWv then
        addProblem(
          StatusCode.FILE_NOT_FOUND,
          SyntaxError(
            s"Can't read the file: ${Option(e.getMessage).getOrElse(e.toString)}",
            placeIn(relativePaths(f.path))
          ),
          relativePaths(f.path)
        )
    }
    loop(texts, _ => true, 0)
    val order = files.map(_._2).zipWithIndex.toMap
    FolderCheck(
      files.filter(_._1.isWv).map(_._2),
      problems
        .result()
        // A mistake in a definition also fails the files that use it
        .distinctBy(p => (p.location.path, p.location.position, p.error.message))
        .sortBy { p =>
          val at = p.location.position
          (order.getOrElse(p.file, Int.MaxValue), at.line, at.column)
        },
      tables,
      brokenSqlFiles.result(),
      Nil
    )

  end run

  private def tables: List[UnknownTable] = unknownTables
    .result()
    .groupBy(_._1)
    .toList
    .sortBy(_._1)
    .map { (name, refs) =>
      UnknownTable(name, refs.map(_._2).distinct, refs.flatMap(_._3).headOption)
    }

  private def pathOf(unit: CompilationUnit): String = relativePaths(unit.relativeFilePath)

  private def withRelativePath(at: SourceLocation): SourceLocation = at.copy(fileName =
    relativePaths.getOrElse(at.path, at.fileName)
  )

  /** A file, for an error without a line */
  private def placeIn(path: String): SourceLocation = SourceLocation(
    path,
    path,
    "",
    LinePosition.NoPosition
  )

  private def addProblem(
      code: StatusCode,
      error: SyntaxError,
      file: String,
      isWarning: Boolean = false,
      causes: List[BrokenDefinition] = Nil
  ): Unit =
    val at =
      if error.location.position.isEmpty then
        placeIn(file)
      else
        withRelativePath(error.location)
    problems +=
      Problem(
        relativePaths.getOrElse(at.path, file),
        code,
        error.copy(location = at),
        isWarning,
        causes
      )

  private def reportSyntaxErrors(unit: CompilationUnit): Unit = unit
    .syntaxErrors
    .foreach { e =>
      val error = e.syntaxError.getOrElse(SyntaxError(messageOf(e), e.sourceLocation))
      addProblem(e.statusCode, error, pathOf(unit))
    }

  /** Report the errors of the typer, and the tables that it didn't find */
  private def report(
      unit: CompilationUnit,
      units: List[CompilationUnit],
      models: ModelReads,
      context: Context
  ): Unit =
    given Context = context.withCompilationUnit(unit)
    unit
      .typerErrors
      .foreach { e =>
        val at      = e.sourceLocation
        val message =
          e match
            case c: ColumnNotFound =>
              c.copy(appliedFragment =
                  c.appliedFragment.map((name, at) => name -> withRelativePath(at))
                )
                .message
            case d: DuplicateTypeDefinition =>
              d.copy(otherLocation = withRelativePath(d.otherLocation)).message
            case _ =>
              e.message
        addProblem(
          e.statusCode,
          SyntaxError(message, at),
          pathOf(unit),
          isWarning = e.severity == TyperError.Severity.Warning,
          causes = causesAt(unit, at)
        )
      }
    unit.lastError match
      case Some(e: WvletLangException) =>
        val at    = placeOf(e, unit, units)
        val error = e.syntaxError.getOrElse(SyntaxError(messageOf(e), at))
        addProblem(e.statusCode, error, pathOf(unit), causes = causesAt(unit, at))
      case Some(e) =>
        addProblem(
          StatusCode.INTERNAL_ERROR,
          SyntaxError(Option(e.getMessage).getOrElse(e.toString), SourceLocation.NoSourceLocation),
          pathOf(unit)
        )
      case None =>
        reportUnknownTables(unit, models)
    reportRecursiveModels(unit, models)

  end report

  /** The typer accepts a model that reads itself, which fails only when a query expands it */
  private def reportRecursiveModels(unit: CompilationUnit, models: ModelReads): Unit = unit
    .unresolvedPlan
    .traverse { case m: ModelDef =>
      models
        .cycleOf(m.name.name)
        .filter(cycle => cycles.add(cycle.toSet))
        .foreach { cycle =>
          addProblem(
            StatusCode.RECURSIVE_MODEL_REFERENCE,
            SyntaxError(
              s"Recursive model reference detected: ${cycle.mkString(" -> ")}",
              unit.sourceFile.sourceLocationAt(m.span.start)
            ),
            pathOf(unit)
          )
        }
    }

  private def reportUnknownTables(unit: CompilationUnit, models: ModelReads): Unit =
    val text = unit.sourceFile.getContentAsString
    unit
      .resolvedPlan
      .foreachNode {
        case r: TableRef if !r.isLocal =>
          val name = r.name.leafName
          // An inlined body has the offsets of another file
          val at =
            if r.span.exists && text.slice(r.span.start, r.span.end).contains(name) then
              unit.sourceFile.sourceLocationAt(r.span.start)
            else
              SourceLocation.NoSourceLocation
          if !models.isModel(r) then
            val place =
              if at.position.isEmpty then
                pathOf(unit)
              else
                s"${pathOf(unit)}:${at.position.line}"
            unknownTables += ((r.name.fullName, place, broken.get(name.toLowerCase)))
        case _ =>
      }

  end reportUnknownTables

  /** Warn of the names that several files define, as a statement may read another one than meant */
  private def reportDuplicates(global: GlobalContext): Unit = global
    .duplicateDefinitions
    .foreach { (name, found) =>
      val paths = found.map(_.stripPrefix("./"))
      addProblem(
        StatusCode.INVALID_ARGUMENT,
        SyntaxError(
          s"'${name}' is defined in ${paths.mkString(", ")}. The definition in ${paths
              .head} is used",
          SourceLocation.NoSourceLocation
        ),
        paths.last,
        isWarning = true
      )
    }

  private def placeOf(
      e: Throwable,
      unit: CompilationUnit,
      units: List[CompilationUnit]
  ): SourceLocation =
    e match
      case w: WvletLangException if w.sourceLocation.position.nonEmpty =>
        w.sourceLocation
      case _ =>
        SourceLocator
          .placeOf(e, unit, unit.unresolvedPlan, units)
          .getOrElse(SourceLocation.NoSourceLocation)

  /**
    * The message of the error without the name of its code and the source line, which it ends with
    */
  private def messageOf(e: WvletLangException): String =
    val name  = s"[${e.statusCode.name}] "
    val frame = e.statusCode.newException("", e.sourceLocation).message.stripPrefix(name)
    Option(e.message).getOrElse(e.toString).stripPrefix(name).stripSuffix(frame).trim

  private def statementsOf(unit: CompilationUnit): List[LogicalPlan] =
    unit.unresolvedPlan match
      case p: PackageDef =>
        p.statements
      case p =>
        List(p)

  /** The offsets of the statement at the place, if it is one of this unit */
  private def statementAt(unit: CompilationUnit, at: SourceLocation): Option[(Int, Int)] =
    if at.path != unit.relativeFilePath || at.position.isEmpty then
      None
    else
      unit.sourceFile.ensureLoaded
      val offset = unit.sourceFile.offsetAt(at.position)
      statementsOf(unit)
        .map(_.span)
        .find(s => s.exists && s.start <= offset && offset < s.end)
        .map(s => (s.start, s.end))

  /** The broken definitions that the statement at the place, or else the file, has the name of */
  private def causesAt(unit: CompilationUnit, at: SourceLocation): List[BrokenDefinition] =
    if broken.isEmpty then
      Nil
    else
      val text         = unit.sourceFile.getContentAsString
      val (start, end) = statementAt(unit, at).getOrElse((0, text.length))
      val words        = UnitNames.wordsOf(text.substring(start, end))
      broken
        .collect {
          case (name, d) if words.contains(name) =>
            d
        }
        .toList
        .sortBy(_.name)

  private def intactText(unit: CompilationUnit): String =
    val text = unit.sourceFile.getContentAsString
    if unit.syntaxErrors.isEmpty then
      text
    else
      statementsOf(unit)
        .map(_.span)
        .filter(_.exists)
        .map(s => text.slice(s.start, s.end))
        .mkString("\n")

  /**
    * Remember the names that the text of the unit defines, and `rest`, what is left of it, doesn't
    */
  private def addBroken(unit: CompilationUnit, rest: String): Unit =
    val text = unit.sourceFile.getContentAsString
    if !(rest eq text) then
      val left = UnitNames.definitionsIn(rest).map(_.toLowerCase)
      UnitNames
        .definitionsIn(text)
        .filterNot(name => left.contains(name.toLowerCase))
        .foreach(name => broken += name.toLowerCase -> BrokenDefinition(name, pathOf(unit)))

  /** The text with spaces in place of the statements, so that the others keep their places */
  private def blank(text: String, statements: List[(Int, Int)]): String =
    val chars = text.toCharArray
    for
      (start, end) <- statements
      i            <- start until end.min(chars.length)
      if chars(i) != '\n' && chars(i) != '\r'
    do
      chars(i) = ' '
    String(chars)

end FolderChecker

/** Which models the bodies of the models of the units read */
private class ModelReads(units: List[CompilationUnit]):
  private lazy val reads: Map[String, List[String]] =
    units
      .filterNot(_.isPreset)
      .flatMap { u =>
        val models = List.newBuilder[(String, List[String])]
        u.unresolvedPlan
          .traverse { case m: ModelDef =>
            val names  = List.newBuilder[String]
            val locals = Set.newBuilder[String]
            m.child
              .foreachNode {
                case r: TableRef if r.name.leafName == r.name.fullName =>
                  names += r.name.leafName
                case a: AliasedRelation =>
                  locals += a.alias.leafName
                case s: SelectAsAlias =>
                  locals += s.target.leafName
                case _ =>
              }
            models += m.name.name -> names.result().filterNot(locals.result())
          }
        models.result()
      }
      .toMap

  def isModel(r: TableRef): Boolean =
    r.name.leafName == r.name.fullName && reads.contains(r.name.leafName)

  /** The names of the models on the way from a model back to itself, if it reads itself */
  def cycleOf(name: String): Option[List[String]] =
    val seen = scala.collection.mutable.Set.empty[String]
    def find(model: String, path: List[String]): Option[List[String]] = reads
      .getOrElse(model, Nil)
      .iterator
      .flatMap { next =>
        if next == name then
          Some((next :: path).reverse)
        else if seen.add(next) then
          find(next, next :: path)
        else
          None
      }
      .nextOption()
    find(name, List(name))

end ModelReads
