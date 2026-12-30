package wvlet.lang.test

import java.nio.file.Files
import java.nio.file.Path

/**
  * What a test of the docs does that a page leaves to its reader, such as making the tables that an
  * example reads. It is in `spec/docs/<page>.wv` or `.sh`, where a comment line
  * `before: <text of a block>` says when the lines below it run.
  *
  * @param before
  *   a text of the block to run it before, or empty for the start of the page
  * @param newSession
  *   true with `in a new session before: <text>`
  */
case class DocSetup(before: String, code: String, newSession: Boolean)

object DocSetup:
  private val Marker = """^(?:--|#) (in a new session )?before: (.*)$""".r

  /** The path in `spec/docs` for a page such as `syntax/types.md` */
  def pathOf(page: String, suffix: String): Path = Path.of(
    "spec/docs",
    page.replaceAll("\\.mdx?$", suffix)
  )

  def of(page: String, suffix: String): List[DocSetup] =
    val file = pathOf(page, suffix)
    if Files.exists(file) then
      Files
        .readString(file)
        .split("""(?m)^(?=(?:--|#) (?:in a new session )?before: )""")
        .toList
        .filter(_.trim.nonEmpty)
        .map { part =>
          val (first, rest) = part.span(_ != '\n')
          first match
            case Marker(session, text) =>
              DocSetup(text.trim, rest, session != null)
            case _ =>
              DocSetup("", part, false)
        }
    else
      Nil

end DocSetup
