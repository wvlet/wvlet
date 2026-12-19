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
import wvlet.lang.engine.expr.Encoding

import java.nio.charset.StandardCharsets

/**
  * The export trailer `Wvlet-Changeset: <database id>/<branch id>@<version>.<tx ordinal>`: the last
  * L-Store changeset a git commit holds
  */
case class GitChangesetTrailer(databaseId: String, branchId: String, version: Long, txOrdinal: Int):
  private def isId(s: String) = s.nonEmpty && s.forall(c => c > ' ' && c != '/' && c != '@')
  if !isId(databaseId) || !isId(branchId) || version < 0 || txOrdinal < 0 then
    throw StatusCode.INVALID_ARGUMENT.newException(s"Not a changeset trailer: ${this}")

  /** The trailer's value */
  def value: String = s"${databaseId}/${branchId}@${version}.${txOrdinal}"

object GitChangesetTrailer:
  private val Pattern = """([^\s/@]+)/([^\s/@]+)@([0-9]+)\.([0-9]+)""".r

  /** Parse a trailer value, or None when it isn't one */
  def parse(value: String): Option[GitChangesetTrailer] =
    value.trim match
      case Pattern(db, branch, v, tx) =>
        for
          version <- v.toLongOption
          ordinal <- tx.toIntOption
        yield GitChangesetTrailer(db, branch, version, ordinal)
      case _ =>
        None

/**
  * Commit message trailers, found and appended as `git interpret-trailers` does: the trailer block
  * is the message's last paragraph after the title when its lines are all `Key: value` trailers (or
  * continuation lines), or when it has a git-generated line (`Signed-off-by: `, `(cherry picked
  * from commit `) and trailers make at least a quarter of it. Trailing empty and `#` lines stay at
  * the end, as git keeps them. Unlike git, existing trailers are kept byte for byte
  */
object GitTrailers:
  /** The key of the export trailer */
  val ChangesetKey: String = "Wvlet-Changeset"

  /** The key of the import trailer, naming the git commit a changeset came from */
  val GitCommitKey: String = "Git-Commit"

  private val gitGeneratedPrefixes = Seq("Signed-off-by: ", "(cherry picked from commit ")

  private def isBlank(l: String): Boolean   = l.forall(_.isWhitespace)
  private def isComment(l: String): Boolean = l.startsWith("#")

  /** The position of the `:` of a trailer line, or -1, as git's find_separator */
  private def separator(l: String): Int =
    var whitespace = false
    var i          = 0
    while i < l.length do
      val c = l(i)
      if c == ':' then
        return i
      if !whitespace && (c.isLetterOrDigit && c < 0x80 || c == '-') then
        ()
      else if i > 0 && (c == ' ' || c == '\t') then
        whitespace = true
      else
        return -1
      i += 1
    -1

  private def isTrailer(l: String): Boolean = separator(l) >= 1 && !l(0).isWhitespace

  /** Lines of `s`, each without its LF; a final line without LF counts too */
  private def lines(s: String): IndexedSeq[String] =
    if s.isEmpty then
      IndexedSeq.empty
    else
      val parts = s.split("\n", -1).toIndexedSeq
      if s.endsWith("\n") then
        parts.dropRight(1)
      else
        parts

  /**
    * The message split into its body lines and its trailing empty and comment lines; as in git, a
    * line of spaces stays in the body
    */
  private def split(message: String): (IndexedSeq[String], IndexedSeq[String]) =
    val ls  = lines(message)
    var end = ls.length
    while end > 0 && (ls(end - 1).isEmpty || isComment(ls(end - 1))) do
      end -= 1
    (ls.take(end), ls.drop(end))

  /** The index of the first line of the trailer block in `body`, if it has one */
  private def blockStart(body: IndexedSeq[String]): Option[Int] =
    val titleEnd = body.indexWhere(l => !isComment(l) && isBlank(l))
    if titleEnd < 0 then
      return None
    var trailers      = 0
    var nonTrailers   = 0
    var continuations = 0
    var recognized    = false
    var onlySpaces    = true
    var i             = body.length - 1
    while i >= titleEnd do
      val l = body(i)
      if isComment(l) then
        nonTrailers += continuations
        continuations = 0
      else if isBlank(l) then
        if !onlySpaces then
          nonTrailers += continuations
          if (recognized && trailers * 3 >= nonTrailers) || (trailers > 0 && nonTrailers == 0) then
            return Some(i + 1)
          return None
      else
        onlySpaces = false
        if gitGeneratedPrefixes.exists(l.startsWith) then
          trailers += 1
          continuations = 0
          recognized = true
        else if isTrailer(l) then
          trailers += 1
          continuations = 0
        else if l(0).isWhitespace then
          continuations += 1
        else
          nonTrailers += 1 + continuations
          continuations = 0
      i -= 1
    None

  end blockStart

  /** The trailers of `message`, in order, with continuation lines joined by a space */
  def parse(message: String): Seq[(String, String)] =
    val (body, _) = split(message)
    blockStart(body) match
      case None =>
        Nil
      case Some(start) =>
        val out                           = Seq.newBuilder[(String, String)]
        var cur: Option[(String, String)] = None
        body
          .drop(start)
          .foreach { l =>
            if isComment(l) then
              ()
            else if isTrailer(l) then
              cur.foreach(out += _)
              val sep = separator(l)
              cur = Some(l.substring(0, sep).trim -> l.substring(sep + 1).trim)
            else if l.nonEmpty && l(0).isWhitespace then
              cur = cur.map((k, v) => k -> s"${v} ${l.trim}".trim)
            else
              cur.foreach(out += _)
              cur = None
          }
        cur.foreach(out += _)
        out.result()

  /** The values of trailers with `key`, compared without case */
  def values(message: String, key: String): Seq[String] = parse(message).collect {
    case (k, v) if k.equalsIgnoreCase(key) =>
      v
  }

  /**
    * Append `key: value` trailers to the message's trailer block, or start one after a blank line.
    * A trailer equal to the block's last one is not added again (git's addIfDifferentNeighbor)
    */
  def append(message: String, trailers: Seq[(String, String)]): String =
    trailers.foreach { (k, _) =>
      if k.isEmpty || separator(s"${k}:") != k.length || k(0).isWhitespace then
        throw StatusCode.INVALID_ARGUMENT.newException(s"Not a trailer key: ${k}")
    }
    val (body, tail)                   = split(message)
    val start                          = blockStart(body)
    var last: Option[(String, String)] = start.flatMap(s =>
      parse(body.mkString("\n") + "\n").lastOption
    )
    val added = Seq.newBuilder[String]
    trailers.foreach { (k, v) =>
      val same = last.exists((lk, lv) => lk.equalsIgnoreCase(k) && lv == v.trim)
      if !same then
        added += s"${k}: ${v}"
        last = Some(k -> v.trim)
    }
    val b = StringBuilder()
    body.foreach(l => b.append(l).append('\n'))
    if start.isEmpty && !body.lastOption.exists(isBlank) then
      b.append('\n')
    added.result().foreach(l => b.append(l).append('\n'))
    tail.foreach(l => b.append(l).append('\n'))
    b.toString

  end append

  /** Append the export trailer */
  def withChangeset(message: String, t: GitChangesetTrailer): String = append(
    message,
    Seq(ChangesetKey -> t.value)
  )

  /** The last export trailer of `message` */
  def changeset(message: String): Option[GitChangesetTrailer] = values(message, ChangesetKey)
    .reverseIterator
    .flatMap(GitChangesetTrailer.parse)
    .nextOption()

  /** Append the import trailer */
  def withGitCommit(message: String, sha: GitSha): String = append(
    message,
    Seq(GitCommitKey -> sha.hex)
  )

  /** The last import trailer of `message` */
  def gitCommit(message: String): Option[GitSha] = values(message, GitCommitKey)
    .reverseIterator
    .filter(GitSha.isValid)
    .map(GitSha(_))
    .nextOption()

end GitTrailers

/** A Git LFS pointer file: the SHA-256 and size of content stored on an LFS server */
case class GitLfsPointer(oid: String, size: Long):
  if !(oid.length == 64 && oid.forall(c => (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) ||
    size < 0
  then
    throw StatusCode.INVALID_ARGUMENT.newException(s"Not an LFS pointer: ${oid} ${size}")

  /** The pointer file's text */
  def format: String = s"version ${GitLfsPointer.Version}\noid sha256:${oid}\nsize ${size}\n"

  def toBytes: Array[Byte] = format.getBytes(StandardCharsets.UTF_8)

object GitLfsPointer:
  /** The spec URL on a pointer's first line */
  val Version: String = "https://git-lfs.github.com/spec/v1"

  /** Pointer files are at most this many bytes, so larger blobs are never parsed */
  val MaxSize: Int = 1024

  /** The pointer to `content` */
  def of(content: Array[Byte]): GitLfsPointer = GitLfsPointer(
    Encoding.sha256(content),
    content.length
  )

  /**
    * The pointer in `bytes`, or None when they are not a pointer file: `version` first, then keys
    * in sorted order, each line ending with LF, with `oid sha256:<hex>` and `size <n>`
    */
  def parse(bytes: Array[Byte]): Option[GitLfsPointer] =
    if bytes.length > MaxSize || bytes.isEmpty || bytes.last != '\n' then
      return None
    val text = String(bytes, StandardCharsets.UTF_8)
    val kvs  = text
      .stripSuffix("\n")
      .split("\n", -1)
      .toSeq
      .map { l =>
        val sp = l.indexOf(' ')
        if sp <= 0 then
          ("", "")
        else
          (l.substring(0, sp), l.substring(sp + 1))
      }
    if kvs.isEmpty || kvs.head != ("version" -> Version) then
      return None
    val rest = kvs.tail
    if rest.exists(_._1.isEmpty) || rest.map(_._1) != rest.map(_._1).sorted ||
      rest.map(_._1).distinct.size != rest.size
    then
      return None
    val m = rest.toMap
    for
      oid  <- m.get("oid").filter(_.startsWith("sha256:")).map(_.stripPrefix("sha256:"))
      size <- m.get("size").filter(s => s.nonEmpty && s.forall(_.isDigit)).flatMap(_.toLongOption)
      if oid.length == 64 && oid.forall(c => (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))
    yield GitLfsPointer(oid, size)

end GitLfsPointer
