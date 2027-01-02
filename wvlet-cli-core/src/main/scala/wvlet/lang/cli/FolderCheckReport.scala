package wvlet.lang.cli

import wvlet.lang.compiler.FolderCheck

/** The text that `wvlet compile` prints for a [[FolderCheck]] */
private[cli] object FolderCheckReport:

  private def count(n: Int, noun: String): String =
    if n == 1 then
      s"${n} ${noun}"
    else
      s"${n} ${noun}s"

  def text(check: FolderCheck, folder: String): String =
    val problems = check.problems.map(problemText)
    val tables   =
      Option.when(check.unknownTables.nonEmpty)(
        (
          "Not checked: no file here defines these tables, which may exist in your database" ::
            check.unknownTables.map(tableText)
        ).mkString("\n")
      )
    val sql =
      Option.when(check.brokenSqlFiles.nonEmpty)(
        (
          "Not checked: these .sql files have syntax errors, which stop other commands that read this folder" ::
            check.brokenSqlFiles.map(f => s"  ${f}")
        ).mkString("\n")
      )
    val folders =
      Option.when(check.skippedFolders.nonEmpty)(
        (
          "Not checked: these folders aren't part of this project. Check one with `wvlet compile -w <folder>`" ::
            check.skippedFolders.map(f => s"  ${f}/")
        ).mkString("\n")
      )
    (problems ++ tables ++ sql ++ folders :+ summary(check, folder)).mkString("\n\n")

  private def problemText(p: FolderCheck.Problem): String =
    val label =
      if p.isWarning then
        "warning: "
      else
        s"[${p.statusCode.name}] "
    val causes = p
      .causes
      .map(c => s"\n  = note: it uses ${c.name} of ${c.file}, which has an error. Fix that first")
    s"${label}${p.error.format}${causes.mkString}"

  private def tableText(t: FolderCheck.UnknownTable): String =
    val shown = t.places.take(3).mkString(", ")
    val more  =
      if t.places.size > 3 then
        s", and ${t.places.size - 3} more"
      else
        ""
    val cause = t.cause.map(c => s": its definition in ${c.file} has an error").getOrElse("")
    s"  ${t.name} (${shown}${more})${cause}"

  private def summary(check: FolderCheck, folder: String): String =
    if check.files.isEmpty then
      val place =
        if folder == "." then
          "this folder"
        else
          folder
      s"No .wv file to check in ${place} or below"
    else
      val warnings = Option
        .when(check.warnings.nonEmpty)(s", ${count(check.warnings.size, "warning")}")
        .getOrElse("")
      val errors =
        if check.errors.isEmpty then
          "no errors"
        else
          s"${count(check.errors.size, "error")} in ${count(
              check.errors.map(_.file).distinct.size,
              "file"
            )}"
      s"Checked ${count(check.files.size, ".wv file")}: ${errors}${warnings}"

end FolderCheckReport
