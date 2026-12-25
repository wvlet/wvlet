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
import wvlet.lang.engine.expr.Sha1

import java.nio.charset.StandardCharsets

/** A git object id: the 40-character lowercase hex SHA-1 of the object's header and body */
case class GitSha(hex: String):
  if !GitSha.isValid(hex) then
    throw StatusCode.INVALID_ARGUMENT.newException(s"Not a git object id: ${hex}")

  /** The 20 raw bytes, as tree entries store them */
  def bytes: Array[Byte]          = Encoding.unhex(hex)
  override def toString: String   = hex
  def abbreviated(n: Int): String = hex.take(n)

object GitSha:
  /** The id of the empty tree */
  val emptyTree: GitSha = GitSha("4b825dc642cb6eb9a060e54bf8d69288fbee4904")

  /** True for 40 lowercase hex characters */
  def isValid(s: String): Boolean =
    s.length == 40 && s.forall(c => (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))

  /** The id of 20 raw bytes */
  def fromBytes(b: Array[Byte]): GitSha = GitSha(Encoding.hex(b))

/** The mode of a tree entry. Wvlet writes files, executables, and trees; it reads all five */
enum GitMode(val octal: String):
  case File       extends GitMode("100644")
  case Executable extends GitMode("100755")
  case Tree       extends GitMode("40000")
  case Symlink    extends GitMode("120000")
  case Gitlink    extends GitMode("160000")

  def isTree: Boolean = this == Tree

object GitMode:
  /**
    * The mode of an octal string. Accepts the zero-padded `040000` of fast-import and the legacy
    * `100664` git reads as a file
    */
  def of(octal: String): GitMode =
    octal match
      case "100644" | "644" | "100664" =>
        File
      case "100755" | "755" =>
        Executable
      case "40000" | "040000" =>
        Tree
      case "120000" =>
        Symlink
      case "160000" =>
        Gitlink
      case other =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Unknown git file mode: ${other}")

/** One entry of a tree object: a file or subtree `name` (no `/`) and its object */
case class GitTreeEntry(name: String, mode: GitMode, sha: GitSha):
  if name.isEmpty || name == "." || name == ".." || name.contains('/') || name.contains('\u0000')
  then
    throw StatusCode.INVALID_ARGUMENT.newException(s"Not a git tree entry name: ${name}")

  private[git] val nameBytes: Array[Byte] = name.getBytes(StandardCharsets.UTF_8)

/**
  * An author or committer: `Name <email> <epoch seconds> <tz>`, where `tz` is `+hhmm` or `-hhmm` as
  * written (git keeps `-0000` apart from `+0000`)
  */
case class GitIdent(name: String, email: String, epochSeconds: Long, tz: String):
  if name.exists(c => c == '<' || c == '>' || c == '\n') ||
    email.exists(c => c == '<' || c == '>' || c == '\n')
  then
    throw StatusCode.INVALID_ARGUMENT.newException(s"Not a git identity: ${name} <${email}>")

  if !GitIdent.isTz(tz) then
    throw StatusCode.INVALID_ARGUMENT.newException(s"Not a git time zone: ${tz}")

  /** The line body after `author ` or `committer ` */
  def format: String = s"${name} <${email}> ${epochSeconds} ${tz}"

  /** The zone offset in minutes east of UTC */
  def offsetMinutes: Int =
    val m = tz.substring(1, 3).toInt * 60 + tz.substring(3, 5).toInt
    if tz.startsWith("-") then
      -m
    else
      m

object GitIdent:
  /** An identity at `epochMillis`, truncated to seconds, in a zone `offsetMinutes` east of UTC */
  def at(name: String, email: String, epochMillis: Long, offsetMinutes: Int = 0): GitIdent =
    val m    = math.abs(offsetMinutes)
    val sign =
      if offsetMinutes < 0 then
        "-"
      else
        "+"
    GitIdent(name, email, Math.floorDiv(epochMillis, 1000L), f"${sign}${m / 60}%02d${m % 60}%02d")

  private def isTz(s: String): Boolean =
    s.length == 5 && (s(0) == '+' || s(0) == '-') && s.drop(1).forall(_.isDigit)

  /** Parse `Name <email> <epoch seconds> <tz>`; the name may be empty */
  def parse(line: String): GitIdent =
    val lt = line.indexOf('<')
    val gt = line.indexOf('>', lt + 1)
    if lt < 0 || gt < 0 then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Not a git identity line: ${line}")
    val name = line.substring(0, lt).stripTrailing()
    val when = line.substring(gt + 1).trim.split(' ')
    if when.length != 2 || !when(0).matches("-?[0-9]+") then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Not a git identity line: ${line}")
    GitIdent(name, line.substring(lt + 1, gt), when(0).toLong, when(1))

/**
  * A commit object without extra headers (no `encoding`, `gpgsig`, or `mergetag`): such a commit
  * written back keeps its id. `message` is written as is, so it usually ends with a newline
  */
case class GitCommit(
    tree: GitSha,
    parents: Seq[GitSha],
    author: GitIdent,
    committer: GitIdent,
    message: String
)

/** Git object ids of blobs, trees, and commits, computed as `git hash-object` does */
object GitObjects:
  private def header(kind: String, size: Long): Array[Byte] = s"${kind} ${size}\u0000".getBytes(
    StandardCharsets.US_ASCII
  )

  /** The id of an object of `kind` (`blob`, `tree`, `commit`, or `tag`) with `body` */
  def hash(kind: String, body: Array[Byte]): GitSha = GitSha.fromBytes(
    Sha1().update(header(kind, body.length)).update(body).digest()
  )

  /** The id of a blob holding `content` */
  def blobSha(content: Array[Byte]): GitSha = hash("blob", content)

  /**
    * The id of a blob of `size` bytes read in pieces, for files too large to hold: `feed` passes
    * each piece to its argument, in order, and the pieces must add up to `size`
    */
  def blobSha(size: Long)(feed: ((Array[Byte], Int, Int) => Unit) => Unit): GitSha =
    val d    = Sha1().update(header("blob", size))
    var seen = 0L
    feed { (b, off, len) =>
      d.update(b, off, len)
      seen += len
    }
    if seen != size then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Blob of ${size} bytes was fed ${seen}")
    GitSha.fromBytes(d.digest())

  /**
    * Entries in git's order: by name bytes, where a tree's name compares as if it ended with `/`.
    * Rejects two entries of one name
    */
  def sortTree(entries: Seq[GitTreeEntry]): Seq[GitTreeEntry] =
    def key(e: GitTreeEntry): Array[Byte] =
      if e.mode.isTree then
        e.nameBytes :+ '/'.toByte
      else
        e.nameBytes
    val sorted = entries
      .map(e => (key(e), e))
      .sortWith((a, b) => compareBytes(a._1, b._1) < 0)
      .map(_._2)
    // A file and a tree of one name sort apart (`a` and `a/`), so compare names, not neighbors
    val names = scala.collection.mutable.HashSet.empty[String]
    sorted.foreach { e =>
      if !names.add(e.name) then
        throw StatusCode.INVALID_ARGUMENT.newException(s"Duplicate tree entry: ${e.name}")
    }
    sorted

  private def compareBytes(a: Array[Byte], b: Array[Byte]): Int =
    val n = math.min(a.length, b.length)
    var i = 0
    while i < n do
      val c = (a(i) & 0xff) - (b(i) & 0xff)
      if c != 0 then
        return c
      i += 1
    a.length - b.length

  /** The body of a tree object: `<mode> <name>\0<20-byte id>` per entry, in git's order */
  def treeBytes(entries: Seq[GitTreeEntry]): Array[Byte] =
    val out = java.io.ByteArrayOutputStream()
    sortTree(entries).foreach { e =>
      out.write(s"${e.mode.octal} ".getBytes(StandardCharsets.US_ASCII))
      out.write(e.nameBytes)
      out.write(0)
      out.write(e.sha.bytes)
    }
    out.toByteArray

  /** The id of a tree with `entries`, in any order */
  def treeSha(entries: Seq[GitTreeEntry]): GitSha = hash("tree", treeBytes(entries))

  /**
    * The root tree of `files`, each a `/`-separated path with a non-tree mode and its object id.
    * `emit` receives every tree object made, subtrees before their parents, so a caller can write
    * them. An empty `files` gives the empty tree
    */
  def buildTree(
      files: Iterable[(String, GitMode, GitSha)],
      emit: (GitSha, Array[Byte]) => Unit = (_, _) => ()
  ): GitSha =
    def build(entries: Seq[(List[String], GitMode, GitSha)]): GitSha =
      val (here, nested) = entries.partition(_._1.tail.isEmpty)
      val files          = here.map((p, mode, sha) => GitTreeEntry(p.head, mode, sha))
      val dirs           = nested
        .groupBy(_._1.head)
        .toSeq
        .map { (name, children) =>
          GitTreeEntry(name, GitMode.Tree, build(children.map((p, m, s) => (p.tail, m, s))))
        }
      val body = treeBytes(files ++ dirs)
      val sha  = hash("tree", body)
      emit(sha, body)
      sha
    build(
      files
        .iterator
        .map { (path, mode, sha) =>
          if mode.isTree then
            throw StatusCode.INVALID_ARGUMENT.newException(s"Not a file mode for ${path}")
          val parts = path.split('/').toList
          if parts.exists(_.isEmpty) then
            throw StatusCode.INVALID_ARGUMENT.newException(s"Not a git path: ${path}")
          (parts, mode, sha)
        }
        .toSeq
    )

  end buildTree

  /** The body of a commit object */
  def commitBytes(c: GitCommit): Array[Byte] =
    val b = StringBuilder()
    b.append(s"tree ${c.tree}\n")
    c.parents.foreach(p => b.append(s"parent ${p}\n"))
    b.append(s"author ${c.author.format}\n")
    b.append(s"committer ${c.committer.format}\n")
    b.append('\n')
    b.append(c.message)
    b.toString.getBytes(StandardCharsets.UTF_8)

  /** The id of a commit */
  def commitSha(c: GitCommit): GitSha = hash("commit", commitBytes(c))

end GitObjects
