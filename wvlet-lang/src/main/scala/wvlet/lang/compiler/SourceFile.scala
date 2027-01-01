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
package wvlet.lang.compiler

import wvlet.lang.api.LinePosition
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.Span
import wvlet.lang.api.StatementSecrets
import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.compiler.parser.WvletScanner
import wvlet.lang.compiler.parser.WvletToken
import wvlet.lang.compiler.parser.Tokens.*
import wvlet.uni.util.ULID

import java.util.concurrent.atomic.AtomicBoolean

object SourceFile:
  object NoSourceFile extends SourceFile(EmptyFile)
  def fromFile(v: VirtualFile): SourceFile         = SourceFile(v)
  def fromFile(file: String): SourceFile           = SourceFile(LocalFile(file))
  def fromWvletString(content: String): SourceFile = fromString(
    s"${ULID.newULIDString}.wv",
    content
  )

  def fromSqlString(content: String): SourceFile = fromString(s"${ULID.newULIDString}.sql", content)
  def fromString(wvName: String, content: String): SourceFile = SourceFile(
    MemoryFile(wvName, content)
  )

class SourceFile(val file: VirtualFile):
  def isEmpty: Boolean          = file eq EmptyFile
  override def toString: String = file.path

  def isSQL: Boolean      = file.isSQL
  def isWv: Boolean       = file.isWv
  def isMarkdown: Boolean = file.isMarkdown
  // isSourceFile excludes markdown until parser is stable
  def isSourceFile: Boolean = file.isSourceFile

  /**
    * Returns the leaf file name
    * @return
    */
  def fileName: String               = file.name
  def relativeFilePath: String       = file.path
  def toCompileUnit: CompilationUnit = CompilationUnit(this)
  def lastUpdatedAt: Long            = file.lastUpdatedAt

  /** Whether the text was given by a host, such as a REPL's statement, rather than by a file */
  def isInMemory: Boolean =
    file match
      case _: MemoryFile | LoadedFile(_: MemoryFile, _) =>
        true
      case _ =>
        false

  private val isLoaded                = AtomicBoolean(false)
  private var content: IArray[Char]   = IArray.emptyCharIArray
  private var lineIndexes: Array[Int] = Array.emptyIntArray

  // Found when a message about the text first needs them, with the text that they are from
  @volatile
  private var secrets: Option[(IArray[Char], StatementSecrets.Values)] = None

  @volatile
  private var parameterValues = StatementSecrets.Values(Nil)

  /** Let messages about the text also hide `values`, which its parameters were replaced by */
  def hideParameters(values: StatementSecrets.Values): Unit =
    parameterValues = values
    secrets = None

  /** Hide the values of parameters that `original` hides, of whose text this is a copy */
  def hideParametersOf(original: SourceFile): Unit = hideParameters(original.parameterValues)

  // The file's time before its text was read
  private var loadedVersion: Long = 0L

  /** Whether the file is another one than the text was read of. False when the file is gone */
  def isChanged: Boolean =
    val t = lastUpdatedAt
    t != 0L && t != loadedVersion

  def ensureLoaded: Unit = getContent

  def getContent: IArray[Char] =
    if isLoaded.compareAndSet(false, true) then
      loadContent
    content

  def getContentAsString: String = getContent.mkString

  /**
    * `message`, such as an error or a log line, without the secrets that this file's text holds,
    * also where it quotes one without the name before it
    */
  def hideSecrets(message: String): String = secretValues.hide(UrlRedaction.redact(message))

  /** The secrets that the text holds, to hide them in messages about it */
  private[compiler] def secretValues: StatementSecrets.Values =
    val text = getContent
    secrets match
      case Some((of, values)) if of.asInstanceOf[AnyRef] eq text.asInstanceOf[AnyRef] =>
        values
      case _ =>
        val values = StatementSecrets.valuesIn(text.mkString) ++ parameterValues
        secrets = Some((text, values))
        values

  private def loadContent: IArray[Char] =
    try
      loadedVersion = lastUpdatedAt
      content = file.content
      lineIndexes = computeLineIndexes
      content
    catch
      case e: Exception if e.getClass.getName.contains("FileNotFound") =>
        // Use the class name for exception matching as FileNotFoundException is not defined in Scala.js
        throw StatusCode.FILE_NOT_FOUND.newException(s"${e.getMessage}", e)

  def reload(): Unit = isLoaded.set(false)

  def length: Int = getContent.length

  private def computeLineIndexes: Array[Int] =
    val txt  = content
    val size = txt.length
    // The first line, the lines after line breaks, and a sentinel for the lookup of a line's end
    var lines = new Array[Int](size / 32 + 8)
    var count = 1
    var i     = 0
    while i < size do
      val ch = txt(i)
      // All line breaks are control characters
      if ch < ' ' && isLineBreakChar(ch) && !(ch == CR && i + 1 < size && txt(i + 1) == LF) then
        if count + 1 >= lines.length then
          lines = java.util.Arrays.copyOf(lines, lines.length * 2)
        lines(count) = i + 1
        count += 1
      i += 1
    lines(count) = size + 1
    java.util.Arrays.copyOf(lines, count + 1)

  private def findLineIndex(offset: Int, hint: Int = -1): Int =
    ensureLoaded
    val idx = java.util.Arrays.binarySearch(lineIndexes, offset)
    if idx >= 0 then
      idx
    else
      -idx - 2

  def sourceLocationAt(offset: Int): SourceLocation =
    val line   = offsetToLine(offset)
    val codeAt = sourceLine(line + 1)
    SourceLocation(
      relativeFilePath,
      fileName,
      codeAt,
      LinePosition(line + 1, offsetToColumn(offset))
    )

  /**
    * 0-origin line index
    * @param offset
    * @return
    */
  def offsetToLine(offset: Int): Int = findLineIndex(offset)

  inline def charAt(pos: Int): Char = content(pos)

  def offsetAt(linePosition: LinePosition): Int =
    val lineStart = lineIndexes(linePosition.line - 1)
    lineStart + linePosition.column - 1

  def sourceLine(line: Int): String =
    ensureLoaded
    val lineIndex = line - 1
    if lineIndex < 0 || lineIndex >= lineIndexes.length - 1 then
      ""
    else
      val start = lineIndexes(lineIndex)
      val end   = lineIndexes(lineIndex + 1) - 1
      if start <= end then
        content.slice(start, end).mkString.stripSuffix("\r")
      else
        ""

  /**
    * Find the start of the line (offset) for the given offset
    */
  def startOfLine(offset: Int): Int =
    val lineStart = findLineIndex(offset)
    lineIndexes(lineStart)

  def nextLine(offset: Int): Int =
    val lineStart = findLineIndex(offset)
    lineIndexes(lineStart + 1)

  def offsetToColumn(offset: Int): Int =
    val lineStart = findLineIndex(offset)
    offset - lineIndexes(lineStart) + 1

end SourceFile
