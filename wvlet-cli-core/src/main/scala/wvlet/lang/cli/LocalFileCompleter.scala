package wvlet.lang.cli

import wvlet.lang.compiler.WorkEnv
import wvlet.uni.cli.Candidate
import wvlet.uni.cli.Completer
import wvlet.uni.cli.Completion
import wvlet.uni.io.IO

import scala.annotation.tailrec
import scala.util.control.NonFatal

/**
  * A simple completer that offers local filesystem paths when the cursor is inside a single-quoted
  * or double-quoted string literal, e.g., from 'pa<TAB>' or from "pa<TAB>". Paths are resolved
  * relative to WorkEnv.path and only local (non-remote) suggestions are provided. Works on the JVM,
  * Node.js, and Native.
  */
case class LocalFileCompleter(workEnv: WorkEnv) extends Completer:

  // The position and the character of the quote that is open at the cursor. Quotes in comments, in
  // backquoted names, and in triple-quoted strings open nothing
  private def openQuote(input: String, cursor: Int): Option[(Int, Char)] =
    val text = input.take(cursor)

    // The position after `close`, or the end of the text
    def after(close: String, from: Int): Int =
      text.indexOf(close, from) match
        case -1 =>
          text.length
        case i =>
          i + close.length

    // The position after the string that opens at `start`; None when it is still open
    def endOfString(start: Int): Option[Int] =
      val quote  = text(start)
      var i      = start + 1
      var closed = false
      while !closed && i < text.length do
        if (quote == '"' && text(i) == '\\') || (quote == '\'' && text.startsWith("''", i)) then
          i += 2
        else
          closed = text(i) == quote
          i += 1
      Option.when(closed)(i)

    @tailrec
    def scan(i: Int): Option[(Int, Char)] =
      if i >= text.length then
        None
      else if text.startsWith("---", i) then
        scan(after("---", i + 3))
      else if text.startsWith("--", i) then
        scan(after("\n", i))
      else if text.startsWith("/*", i) then
        scan(after("*/", i + 2))
      else if text.startsWith("\"\"\"", i) then
        scan(after("\"\"\"", i + 3))
      else if text(i) == '`' then
        scan(after("`", i + 1))
      else if text(i) == '\'' || text(i) == '"' then
        endOfString(i) match
          case Some(end) =>
            scan(end)
          case None =>
            Some((i, text(i)))
      else
        scan(i + 1)

    scan(0)

  end openQuote

  private def unescapeQuotes(s: String, quoteChar: Char): String =
    if quoteChar == '\'' then
      s.replace("''", "'")
    else
      s.replace("\\\"", "\"")

  override def complete(input: String, cursor: Int): Completion =
    val noCompletion = Completion(cursor, Seq.empty)

    val (quoteStart, quoteChar) = openQuote(input, cursor).getOrElse((-1, ' '))
    // An existing closing quote is kept
    val closingQuote =
      if quoteStart >= 0 then
        input.indexOf(quoteChar, cursor)
      else
        -1

    if quoteStart < 0 then
      noCompletion
    else
      // Extract the in-quote prefix up to the cursor
      val afterQuote   = quoteStart + 1
      val prefixInWord = unescapeQuotes(input.substring(afterQuote, cursor), quoteChar)

      // Resolve the typed directory (relative to the work folder) and the leaf prefix
      val (dir, leafPrefix) =
        val lastSep = prefixInWord.lastIndexOf('/')
        if lastSep >= 0 then
          (prefixInWord.substring(0, lastSep + 1), prefixInWord.substring(lastSep + 1))
        else
          ("", prefixInWord)
      val baseDir =
        if dir.startsWith("/") then
          IO.path(dir)
        else if dir.isEmpty then
          IO.path(workEnv.path)
        else
          IO.path(workEnv.path, dir)

      val isFolder =
        try
          IO.isDirectory(baseDir)
        catch
          // Text that can't be a path, such as with a NUL
          case _: IllegalArgumentException =>
            false
      if !isFolder then
        noCompletion
      else
        def escapeQuotes(s: String, quoteChar: Char): String =
          quoteChar match
            case '\'' =>
              s.replace("'", "''")
            case '"' =>
              s.replace("\"", "\\\"")
            case _ =>
              s

        val showHidden = leafPrefix.startsWith(".")
        val entries    =
          (
            try
              IO.list(baseDir)
            catch
              case NonFatal(_) =>
                Seq.empty
          ).map(_.fileName)
            .filter(name => showHidden || !name.startsWith("."))
            .filter(name => name.toLowerCase.startsWith(leafPrefix.toLowerCase))
            .sortBy(_.toLowerCase)
            .take(200)

        // Build candidates for each entry, keeping the directory as typed
        val candidates = entries.map { name =>
          val isDir   = IO.isDirectory(baseDir / name)
          val relPath = s"${dir}${name}"
          val display =
            if isDir then
              s"${name}/"
            else
              name
          val valuePath =
            escapeQuotes(relPath, quoteChar) + (
              if isDir then
                "/"
              else
                ""
            )
          if isDir || closingQuote >= 0 then
            // Keep typing into a directory, or before the closing quote that is already there
            Candidate(valuePath, display, complete = false)
          else
            // Close the quote. A complete candidate is followed by a space
            Candidate(s"${valuePath}${quoteChar}", display, complete = true)
        }
        // Replace the in-quote text before the cursor with the candidate path
        Completion(afterQuote, candidates.toSeq)
      end if
    end if

  end complete

end LocalFileCompleter
