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
package wvlet.lang.engine.catalog.lstore.git

import wvlet.lang.api.StatusCode

import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.io.OutputStream
import java.nio.charset.StandardCharsets
import scala.collection.mutable.ArrayBuffer

/** The content of a file change: bytes in the stream, a blob's mark, or an existing blob */
enum GitDataRef:
  case Inline(bytes: Array[Byte])
  case Mark(id: Int)
  case Object(sha: GitSha)

/** A commit named in `from` or `merge`: by mark, by id, or by a ref such as `refs/heads/main` */
enum GitCommitRef:
  case Mark(id: Int)
  case Object(sha: GitSha)
  case Ref(name: String)

  def format: String =
    this match
      case Mark(id) =>
        s":${id}"
      case Object(sha) =>
        sha.hex
      case Ref(name) =>
        name

object GitCommitRef:
  /** Parse `:<mark>`, a 40-hex id, or a ref name */
  def parse(s: String): GitCommitRef =
    if s.startsWith(":") then
      Mark(GitStream.markId(s))
    else if GitSha.isValid(s) then
      Object(GitSha(s))
    else
      Ref(s)

/** A file command of a commit; paths are relative to the root, with `/` between folders */
enum GitFileChange:
  case Modify(mode: GitMode, data: GitDataRef, path: String)
  case Delete(path: String)
  case Rename(from: String, to: String)
  case Copy(from: String, to: String)
  case DeleteAll

/**
  * A command of a `git fast-import` / `git fast-export` stream. Messages are UTF-8 text, written as
  * is (fast-export ends them with a newline when the commit's does)
  */
enum GitStreamCommand:
  case Blob(mark: Option[Int], originalOid: Option[GitSha], data: Array[Byte])
  case Commit(
      ref: String,
      mark: Option[Int],
      originalOid: Option[GitSha],
      author: Option[GitIdent],
      committer: GitIdent,
      message: String,
      from: Option[GitCommitRef],
      merges: Seq[GitCommitRef],
      changes: Seq[GitFileChange],
      encoding: Option[String] = None
  )

  case Reset(ref: String, from: Option[GitCommitRef])
  case Tag(
      name: String,
      mark: Option[Int],
      from: GitCommitRef,
      originalOid: Option[GitSha],
      tagger: Option[GitIdent],
      message: String
  )

  case Feature(text: String)
  case Progress(text: String)
  case Done

end GitStreamCommand

/** Shared syntax of the stream: marks and C-style quoted paths */
object GitStream:
  private[git] def markId(s: String): Int =
    if s.length < 2 || s(0) != ':' || !s.drop(1).forall(_.isDigit) || s == ":0" then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Not a git stream mark: ${s}")
    s.drop(1).toInt

  /** Quote a path in C style when the stream would misread it: control bytes, `"`, `\`, or space */
  def quotePath(path: String, quoteSpace: Boolean = false): String =
    val needs =
      path.exists(c => c < 0x20 || c == 0x7f || c == '"' || c == '\\') ||
        (quoteSpace && path.contains(' '))
    if !needs then
      path
    else
      val b = StringBuilder("\"")
      path.foreach {
        case '"' =>
          b.append("\\\"")
        case '\\' =>
          b.append("\\\\")
        case '\n' =>
          b.append("\\n")
        case '\t' =>
          b.append("\\t")
        case c if c < 0x20 || c == 0x7f =>
          b.append(f"\\${c.toInt}%03o")
        case c =>
          b.append(c)
      }
      b.append('"').toString

  /**
    * Read a path at `start` of `line`: a C-style quoted path (octal escapes are UTF-8 bytes), or
    * the text up to a space (`toSpace`) or the end. Returns the path and the index after it
    */
  def readPath(line: String, start: Int, toSpace: Boolean): (String, Int) =
    if start < line.length && line(start) == '"' then
      val bytes = ByteArrayOutputStream()
      var i     = start + 1
      while i < line.length && line(i) != '"' do
        line(i) match
          case '\\' if i + 1 < line.length =>
            line(i + 1) match
              case d if d >= '0' && d <= '7' =>
                val digits = line.slice(i + 1, i + 4)
                if digits.length != 3 || !digits.forall(c => c >= '0' && c <= '7') then
                  throw StatusCode.INVALID_ARGUMENT.newException(s"Bad octal escape: ${line}")
                bytes.write(Integer.parseInt(digits, 8))
                i += 4
              case e =>
                val c =
                  e match
                    case 'n' =>
                      '\n'
                    case 't' =>
                      '\t'
                    case 'r' =>
                      '\r'
                    case 'a' =>
                      '\u0007'
                    case 'b' =>
                      '\b'
                    case 'f' =>
                      '\f'
                    case 'v' =>
                      '\u000b'
                    case other =>
                      other
                bytes.write(c.toInt)
                i += 2
          case _ =>
            // Copy a run of plain characters at once, so surrogate pairs stay together
            var j = i + 1
            while j < line.length && line(j) != '"' && line(j) != '\\' do
              j += 1
            bytes.write(line.substring(i, j).getBytes(StandardCharsets.UTF_8))
            i = j
      end while
      if i >= line.length then
        throw StatusCode.INVALID_ARGUMENT.newException(s"Unterminated quoted path: ${line}")
      (String(bytes.toByteArray, StandardCharsets.UTF_8), i + 1)
    else
      val end =
        if toSpace then
          val s = line.indexOf(' ', start)
          if s < 0 then
            line.length
          else
            s
        else
          line.length
      (line.substring(start, end), end)

end GitStream

/**
  * Writes a `git fast-import` stream to `out`. Data uses the byte-count form, so content needs no
  * escaping. Call [[flush]] (or write [[GitStreamCommand.Done]]) at the end
  */
class GitFastImportWriter(out: OutputStream):
  private def line(s: String): Unit =
    out.write(s.getBytes(StandardCharsets.UTF_8))
    out.write('\n')

  private def data(bytes: Array[Byte]): Unit =
    line(s"data ${bytes.length}")
    out.write(bytes)
    out.write('\n')

  private def mark(m: Option[Int]): Unit = m.foreach(id => line(s"mark :${id}"))

  /** Write one command */
  def write(cmd: GitStreamCommand): Unit =
    cmd match
      case GitStreamCommand.Blob(m, oid, bytes) =>
        line("blob")
        mark(m)
        oid.foreach(o => line(s"original-oid ${o}"))
        data(bytes)
      case c: GitStreamCommand.Commit =>
        line(s"commit ${c.ref}")
        mark(c.mark)
        c.originalOid.foreach(o => line(s"original-oid ${o}"))
        c.author.foreach(a => line(s"author ${a.format}"))
        line(s"committer ${c.committer.format}")
        c.encoding.foreach(e => line(s"encoding ${e}"))
        data(c.message.getBytes(StandardCharsets.UTF_8))
        c.from.foreach(f => line(s"from ${f.format}"))
        c.merges.foreach(m => line(s"merge ${m.format}"))
        c.changes.foreach(change)
        out.write('\n')
      case GitStreamCommand.Reset(ref, from) =>
        line(s"reset ${ref}")
        from.foreach(f => line(s"from ${f.format}"))
        out.write('\n')
      case t: GitStreamCommand.Tag =>
        line(s"tag ${t.name}")
        mark(t.mark)
        line(s"from ${t.from.format}")
        t.originalOid.foreach(o => line(s"original-oid ${o}"))
        t.tagger.foreach(a => line(s"tagger ${a.format}"))
        data(t.message.getBytes(StandardCharsets.UTF_8))
      case GitStreamCommand.Feature(text) =>
        line(s"feature ${text}")
      case GitStreamCommand.Progress(text) =>
        line(s"progress ${text}")
      case GitStreamCommand.Done =>
        line("done")
        out.flush()

  private def change(c: GitFileChange): Unit =
    import GitStream.quotePath
    c match
      case GitFileChange.Modify(mode, GitDataRef.Inline(bytes), path) =>
        line(s"M ${mode.octal} inline ${quotePath(path)}")
        data(bytes)
      case GitFileChange.Modify(mode, GitDataRef.Mark(id), path) =>
        line(s"M ${mode.octal} :${id} ${quotePath(path)}")
      case GitFileChange.Modify(mode, GitDataRef.Object(sha), path) =>
        line(s"M ${mode.octal} ${sha} ${quotePath(path)}")
      case GitFileChange.Delete(path) =>
        line(s"D ${quotePath(path)}")
      case GitFileChange.Rename(from, to) =>
        line(s"R ${quotePath(from, quoteSpace = true)} ${quotePath(to)}")
      case GitFileChange.Copy(from, to) =>
        line(s"C ${quotePath(from, quoteSpace = true)} ${quotePath(to)}")
      case GitFileChange.DeleteAll =>
        line("deleteall")

  /** Write each command */
  def writeAll(cmds: IterableOnce[GitStreamCommand]): Unit = cmds.iterator.foreach(write)

  def flush(): Unit = out.flush()

end GitFastImportWriter

object GitFastImport:
  /** The stream of `cmds` as bytes */
  def toBytes(cmds: Seq[GitStreamCommand]): Array[Byte] =
    val out = ByteArrayOutputStream()
    val w   = GitFastImportWriter(out)
    w.writeAll(cmds)
    w.flush()
    out.toByteArray

/**
  * Parses a `git fast-export` stream (or any fast-import stream of the commands in
  * [[GitStreamCommand]]): blobs, commits with `M`/`D`/`R`/`C`/`deleteall`, resets, tags, and data
  * in the byte-count and delimited forms. Skips `option`, `checkpoint`, comments, and a commit's
  * `gpgsig`; refuses note changes (`N`)
  */
object GitFastExport:
  /** Parse a whole stream held in memory */
  def parse(bytes: Array[Byte]): Seq[GitStreamCommand] = parse(ByteArrayInputStream(bytes)).toSeq

  /** Parse a stream lazily, one command at a time */
  def parse(in: InputStream): Iterator[GitStreamCommand] = Parser(in)

  private class Parser(in: InputStream) extends Iterator[GitStreamCommand]:
    private val buf                        = new Array[Byte](65536)
    private var pos                        = 0
    private var lim                        = 0
    private var pushedBack: Option[String] = None
    private var nextCmd: GitStreamCommand  = null
    private var finished                   = false

    private def fill(): Boolean =
      if pos < lim then
        true
      else
        lim = in.read(buf)
        pos = 0
        lim > 0

    /** The next line without its LF, or None at the end */
    private def readLine(): Option[String] =
      pushedBack match
        case some @ Some(_) =>
          pushedBack = None
          some
        case None =>
          val out  = ByteArrayOutputStream()
          var seen = false
          var eol  = false
          while !eol && fill() do
            seen = true
            var i = pos
            while i < lim && buf(i) != '\n' do
              i += 1
            out.write(buf, pos, i - pos)
            if i < lim then
              eol = true
              pos = i + 1
            else
              pos = lim
          if seen then
            Some(String(out.toByteArray, StandardCharsets.UTF_8))
          else
            None

    private def readBytes(n: Int): Array[Byte] =
      val out = new Array[Byte](n)
      var got = 0
      while got < n do
        if !fill() then
          throw StatusCode.INVALID_ARGUMENT.newException(s"Stream ended inside data of ${n} bytes")
        val k = math.min(n - got, lim - pos)
        System.arraycopy(buf, pos, out, got, k)
        pos += k
        got += k
      out

    private def skipOptionalLf(): Unit =
      if pushedBack.isEmpty && fill() && buf(pos) == '\n' then
        pos += 1

    private def fail(msg: String): Nothing = throw StatusCode.INVALID_ARGUMENT.newException(msg)

    private def require(): String = readLine().getOrElse(fail("Unexpected end of the stream"))

    private def readData(): Array[Byte] =
      val l = require()
      if !l.startsWith("data ") then
        fail(s"Expected data, found: ${l}")
      val arg = l.substring(5)
      if arg.startsWith("<<") then
        val delim = arg.substring(2)
        val out   = ByteArrayOutputStream()
        var l2    = require()
        while l2 != delim do
          out.write(l2.getBytes(StandardCharsets.UTF_8))
          out.write('\n')
          l2 = require()
        skipOptionalLf()
        out.toByteArray
      else
        val n = arg.toLongOption.filter(n => n >= 0 && n <= Int.MaxValue).getOrElse(fail(l))
        val b = readBytes(n.toInt)
        skipOptionalLf()
        b

    /** The value of an optional `<prefix><value>` line */
    private def optional(prefix: String): Option[String] =
      readLine() match
        case Some(l) if l.startsWith(prefix) =>
          Some(l.substring(prefix.length))
        case other =>
          pushedBack = other
          None

    private def readMark(): Option[Int]      = optional("mark ").map(GitStream.markId)
    private def readOid(): Option[GitSha]    = optional("original-oid ").map(GitSha(_))
    private def utf8(b: Array[Byte]): String = String(b, StandardCharsets.UTF_8)

    private def parseChange(l: String): Option[GitFileChange] =
      if l == "deleteall" then
        Some(GitFileChange.DeleteAll)
      else if l.startsWith("M ") then
        val s1 = l.indexOf(' ', 2)
        val s2 = l.indexOf(' ', s1 + 1)
        if s1 < 0 || s2 < 0 then
          fail(s"Malformed file change: ${l}")
        val mode = GitMode.of(l.substring(2, s1))
        val ref  = l.substring(s1 + 1, s2)
        val path = GitStream.readPath(l, s2 + 1, toSpace = false)._1
        val data =
          if ref == "inline" then
            GitDataRef.Inline(readData())
          else if ref.startsWith(":") then
            GitDataRef.Mark(GitStream.markId(ref))
          else
            GitDataRef.Object(GitSha(ref))
        Some(GitFileChange.Modify(mode, data, path))
      else if l.startsWith("D ") then
        Some(GitFileChange.Delete(GitStream.readPath(l, 2, toSpace = false)._1))
      else if l.startsWith("R ") || l.startsWith("C ") then
        val (from, end) = GitStream.readPath(l, 2, toSpace = true)
        if end >= l.length || l(end) != ' ' then
          fail(s"Malformed file change: ${l}")
        val to = GitStream.readPath(l, end + 1, toSpace = false)._1
        if l(0) == 'R' then
          Some(GitFileChange.Rename(from, to))
        else
          Some(GitFileChange.Copy(from, to))
      else if l.startsWith("N ") then
        fail(s"Note changes are not supported: ${l}")
      else
        None

    private def parseCommit(ref: String): GitStreamCommand =
      val mark      = readMark()
      val oid       = readOid()
      val author    = optional("author ").map(GitIdent.parse)
      val committer = GitIdent.parse(
        optional("committer ").getOrElse(fail(s"Commit ${ref} has no committer"))
      )
      var encoding: Option[String] = None
      var more                     = true
      while more do
        readLine() match
          case Some(l) if l.startsWith("gpgsig ") =>
            readData()
          case Some(l) if l.startsWith("encoding ") =>
            encoding = Some(l.substring(9))
          case other =>
            pushedBack = other
            more = false
      val message = utf8(readData())
      val from    = optional("from ").map(GitCommitRef.parse)
      val merges  = ArrayBuffer.empty[GitCommitRef]
      var m       = optional("merge ")
      while m.isDefined do
        merges += GitCommitRef.parse(m.get)
        m = optional("merge ")
      val changes = ArrayBuffer.empty[GitFileChange]
      var done    = false
      while !done do
        readLine() match
          case Some(l) =>
            parseChange(l) match
              case Some(c) =>
                changes += c
              case None =>
                if l.nonEmpty then
                  pushedBack = Some(l)
                done = true
          case None =>
            done = true
      GitStreamCommand.Commit(
        ref,
        mark,
        oid,
        author,
        committer,
        message,
        from,
        merges.toSeq,
        changes.toSeq,
        encoding
      )

    end parseCommit

    private def parseNext(): Option[GitStreamCommand] =
      var result: Option[GitStreamCommand] = None
      var eof                              = false
      while result.isEmpty && !eof do
        readLine() match
          case None =>
            eof = true
          case Some(l)
              if l.isEmpty || l.startsWith("#") || l.startsWith("option ") || l == "checkpoint" =>
          case Some("blob") =>
            val mark = readMark()
            val oid  = readOid()
            result = Some(GitStreamCommand.Blob(mark, oid, readData()))
          case Some(l) if l.startsWith("commit ") =>
            result = Some(parseCommit(l.substring(7)))
          case Some(l) if l.startsWith("reset ") =>
            val from = optional("from ").map(GitCommitRef.parse)
            result = Some(GitStreamCommand.Reset(l.substring(6), from))
          case Some(l) if l.startsWith("tag ") =>
            val mark   = readMark()
            val from   = GitCommitRef.parse(optional("from ").getOrElse(fail(s"No from: ${l}")))
            val oid    = readOid()
            val tagger = optional("tagger ").map(GitIdent.parse)
            result = Some(
              GitStreamCommand.Tag(l.substring(4), mark, from, oid, tagger, utf8(readData()))
            )
          case Some(l) if l.startsWith("feature ") =>
            result = Some(GitStreamCommand.Feature(l.substring(8)))
          case Some(l) if l.startsWith("progress ") =>
            result = Some(GitStreamCommand.Progress(l.substring(9)))
          case Some("done") =>
            result = Some(GitStreamCommand.Done)
          case Some(l) =>
            fail(s"Unknown fast-export command: ${l}")
      end while
      result

    end parseNext

    override def hasNext: Boolean =
      if nextCmd == null && !finished then
        parseNext() match
          case Some(c) =>
            nextCmd = c
          case None =>
            finished = true
      nextCmd != null

    override def next(): GitStreamCommand =
      if !hasNext then
        throw java.util.NoSuchElementException("End of the fast-export stream")
      val c = nextCmd
      nextCmd = null
      c

  end Parser

end GitFastExport
