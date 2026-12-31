package wvlet.lang.cli

import wvlet.lang.compiler.lsp.CompletionItem
import wvlet.lang.compiler.lsp.CompletionItemKind
import wvlet.uni.cli.Candidate
import wvlet.uni.cli.Completer
import wvlet.uni.cli.Completion
import wvlet.uni.test.UniTest

class NameCompleterTest extends UniTest:

  private val files: Completer = (_, cursor) => Completion(cursor, Seq(Candidate("a-file")))

  private def completerOf(items: CompletionItem*): Completer = InputCompleter(
    files,
    NameCompleter((_, _) => items.toList, Set("clip", "clip-result", "git", "context"))
  )

  private def column(name: String)   = CompletionItem(name, CompletionItemKind.Field, "int")
  private def keyword(name: String)  = CompletionItem(name, CompletionItemKind.Keyword, "keyword")
  private def function(name: String) = CompletionItem(name, CompletionItemKind.Function, "f")

  private def valuesAt(completer: Completer, input: String): (Int, Seq[String]) =
    val c = completer.complete(input, input.length)
    (c.start, c.candidates.map(_.value))

  test("complete the word before the cursor in any case"):
    val c = completerOf(column("Region"), keyword("return"), column("price"))
    valuesAt(c, "from t where re") shouldBe (13, Seq("Region", "return"))
    valuesAt(c, "from t where t.PR") shouldBe (15, Seq("price"))

  test("add a space after a keyword only"):
    val c = completerOf(column("name_a"), keyword("where"))
    c.complete("na", 2).candidates.map(_.complete) shouldBe Seq(false)
    c.complete("wh", 2).candidates.map(_.complete) shouldBe Seq(true)

  test("show the overloads of a function once"):
    valuesAt(completerOf(function("round"), function("round")), "select ro") shouldBe
      (7, Seq("round"))

  test("quote names that need it"):
    val c = completerOf(column("first name"), column("from"), keyword("from"))
    valuesAt(c, "select fi") shouldBe (7, Seq("`first name`"))
    valuesAt(c, "select fr") shouldBe (7, Seq("`from`", "from"))
    // The backquote is there already, and a keyword isn't a name
    valuesAt(c, "select `first na") shouldBe (7, Seq("`first name`"))
    valuesAt(c, "select `fr") shouldBe (7, Seq("`from`"))

  test("quote the name of a model"):
    val c = completerOf(CompletionItem("daily sales", CompletionItemKind.Class, "model"))
    valuesAt(c, "from dai") shouldBe (5, Seq("`daily sales`"))
    valuesAt(c, "from `dai") shouldBe (5, Seq("`daily sales`"))

  test("look up a name in open backquotes without them"):
    var asked = List.empty[(String, Int)]
    val c     = NameCompleter(
      (text, offset) =>
        asked = (text, offset) :: asked
        List(column("first name"))
      ,
      Set.empty
    )
    c.complete("from t select `fi, x", 17).candidates.map(_.value) shouldBe Seq("`first name`")
    // The closing backquote stays
    c.complete("from t select `fi`, x", 17).candidates.map(_.value) shouldBe Seq("`first name")
    asked.distinct shouldBe List(("from t select , x", 14))

  test("complete files only inside a string, and nothing in a comment"):
    val c = completerOf(column("where_id"))
    valuesAt(c, "from 'wh")._2 shouldBe Seq("a-file")
    valuesAt(c, "from \"wh")._2 shouldBe Seq("a-file")
    // After the closing quote
    valuesAt(c, "from 'data.csv' wh")._2 shouldBe Seq("where_id")
    valuesAt(c, "from t -- wh")._2 shouldBe Seq.empty

  test("complete commands at the start of the input, but not their arguments"):
    val c = completerOf(keyword("concat"), keyword("select"))
    valuesAt(c, "con") shouldBe (0, Seq("context", "concat"))
    valuesAt(c, "clip-r") shouldBe (0, Seq("clip-result"))
    valuesAt(c, "git se")._2 shouldBe Seq.empty
    valuesAt(c, "! se")._2 shouldBe Seq.empty

  test("cut a long list without hiding that names differ"):
    val many = (100 until 200).map(i => column(s"col_${i}"))
    val c    = completerOf((many :+ column("cost"))*).complete("select c", 8).candidates
    c.size shouldBe NameCompleter.maxCandidates + 1
    c.last shouldBe Candidate("co", "... 41 more", complete = false)

end NameCompleterTest
