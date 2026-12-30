package wvlet.lang.test

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*

/** A code block of a Markdown page, with the 1-origin line of its fence */
case class DocBlock(line: Int, lang: String, info: String, code: String):
  /** The file name in `title="..."` */
  def title: Option[String] = """title=["']([^"']+)["']""".r.findFirstMatchIn(info).map(_.group(1))

  def hasMark(mark: String): Boolean = info.split("\\s+").contains(mark)

object DocBlock:
  /** The folder of the docs site's pages */
  val docs: Path = Path.of("website/docs")

  private val fence = """^(\s*)```(\w*)\s*(.*)$""".r

  def extract(text: String): List[DocBlock] =
    val lines  = text.linesIterator.toIndexedSeq
    val blocks = List.newBuilder[DocBlock]
    var i      = 0
    while i < lines.size do
      lines(i) match
        case fence(indent, lang, info) =>
          val body = lines.drop(i + 1).takeWhile(!_.trim.startsWith("```"))
          blocks += DocBlock(i + 1, lang, info, body.map(_.stripPrefix(indent)).mkString("\n"))
          i += body.size + 1
        case _ =>
      i += 1
    blocks.result()

  /** The blocks of each page of the docs, by its path in [[docs]] */
  def ofPages(): List[(String, List[DocBlock])] =
    val walk = Files.walk(docs)
    try walk
        .iterator()
        .asScala
        .filter(f => f.toString.endsWith(".md") || f.toString.endsWith(".mdx"))
        .toList
        .sortBy(_.toString)
        .map(f => docs.relativize(f).toString -> extract(Files.readString(f)))
    finally walk.close()

end DocBlock
