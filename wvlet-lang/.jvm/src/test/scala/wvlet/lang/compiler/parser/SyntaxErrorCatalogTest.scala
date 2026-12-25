package wvlet.lang.compiler.parser

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.SourceFile
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/**
  * Common mistakes with the full message that a user sees. `spec/syntax-errors/<language>.txt` has
  * entries of `=== <name>`, the query, `=>`, and the message. When a message changes on purpose,
  * copy the file that this test writes to `target/syntax-errors/`
  */
class SyntaxErrorCatalogTest extends UniTest:

  private case class Mistake(name: String, query: String, message: String):
    def text: String = s"=== ${name}\n${query}\n=>\n${message}\n"

  private def read(path: Path): List[Mistake] = Files
    .readString(path)
    .split("(?m)^=== ")
    .toList
    .tail
    .map { entry =>
      val Array(head, message) = entry.split("\n=>\n", 2): @unchecked
      val Array(name, query)   = head.split("\n", 2): @unchecked
      Mistake(name, query, message.trim)
    }

  private def messageOf(query: String, extension: String): String =
    try
      ParserPhase.parseOnly(CompilationUnit(SourceFile.fromString(s"query.${extension}", query)))
      "(accepted)"
    catch
      case e: WvletLangException if e.statusCode == StatusCode.SYNTAX_ERROR =>
        // Trailing spaces of an empty margin don't survive editors
        e.getMessage.linesIterator.map(_.stripTrailing).mkString("\n")

  private val tokenNames = (WvletToken.values.map(_.toString) ++ SqlToken.values.map(_.toString))
    .filter(_.contains("_"))
    .toSet ++ Set("EOF", "IDENTIFIER", "WvletParser", "SqlParser", ".scala", "<eof>")

  for (language, extension) <- List("wvlet" -> "wv", "sql" -> "sql") do
    val file     = Path.of("spec/syntax-errors", s"${language}.txt")
    val mistakes = read(file)

    test(s"explain common mistakes in ${language}") {
      val actual = mistakes.map(m => m.copy(message = messageOf(m.query, extension)))
      val out    = Path.of("target/syntax-errors", s"${language}.txt")
      Files.createDirectories(out.getParent)
      Files.writeString(out, actual.map(_.text).mkString("\n"))
      for (e, a) <- mistakes.zip(actual) do
        (e.name, a.message) shouldBe (e.name, e.message)
    }

    test(s"use the words of a user in ${language}") {
      for m <- mistakes do
        val message = messageOf(m.query, extension)
        tokenNames.filter(message.contains) shouldBe Set.empty
    }

  test("hide the credentials of a URL in a message") {
    val url = "https://user:s3cret@example.com/a/long/folder/name/of/a/file.parquet"
    for q <- List(s"from t select a '${url}' 1", s"from t group '${url}'") do
      messageOf(q, "wv") shouldNotContain "s3cret"
      messageOf(q, "sql") shouldNotContain "s3cret"
  }

end SyntaxErrorCatalogTest
