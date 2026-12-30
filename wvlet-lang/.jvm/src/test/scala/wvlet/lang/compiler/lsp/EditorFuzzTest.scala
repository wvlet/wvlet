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
package wvlet.lang.compiler.lsp

import wvlet.lang.compiler.CompiledText
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.TextMutator
import wvlet.uni.test.UniTest
import wvlet.uni.test.check.Gen
import wvlet.uni.test.check.Shrink

import scala.util.Random

/**
  * An editor asks for completions, hovers, and definitions at any place of a text that is often
  * half-written. Each must answer soon, without dropping a crash on the way. See design/testing.md
  */
class EditorFuzzTest extends UniTest:

  override protected def fuzzConfig = super
    .fuzzConfig
    .withSeed(1)
    .withSlowInputMillis(2000)
    .withCorpusDir("wvlet-lang/src/test/resources/fuzz")

  // As in an editor, whose requests share a compiler
  private lazy val compiler   = CompiledText.compilerOf(DBType.DuckDB)
  private lazy val specs      = TextMutator.specs(".wv", List("spec"))
  private lazy val mutator    = TextMutator(specs, isSql = false)
  private lazy val withModels = TextMutator(
    specs.filter(s => s.contains("model ") && s.contains("from ")),
    isSql = false
  )

  private val definedNames = "\\b(?:model|type)\\s+(\\w+)".r

  /** The uses of the text's models and types: only from there is a definition to go to */
  private def usesIn(text: String): IndexedSeq[TextMutator.Token] =
    val defined = definedNames.findAllMatchIn(text).map(m => m.group(1) -> m.start(1)).toMap
    TextMutator
      .tokensOf(text, isSql = false)
      .filter(n => n.kind == "name" && defined.get(n.text).exists(_ != n.start))

  private lazy val withUses = specs.filter(s => usesIn(s).nonEmpty)

  private class Counts:
    var inputs      = 0
    var columns     = 0
    var hovers      = 0
    var definitions = 0

    override def toString =
      s"${inputs} inputs, ${columns} with columns, ${hovers} with a hover, ${definitions} with a definition"

  private def ask(text: String, offset: Int, counts: Counts, isDeepText: Boolean = false): Unit =
    // The providers drop every error, so look at what they drop
    var crash: Option[Throwable] = None
    IgnoredErrors.observe { e =>
      if crash.isEmpty && CompiledText.isCrash(e, isDeepText) then
        crash = Some(e)
    } {
      counts.inputs += 1
      if CompletionProvider
          .complete(text, offset, compiler)
          .exists(_.kind == CompletionItemKind.Field)
      then
        counts.columns += 1
      if HoverProvider.hover(text, offset, compiler).nonEmpty then
        counts.hovers += 1
      if DefinitionProvider.definition(text, offset, compiler).nonEmpty then
        counts.definitions += 1
    }
    crash.foreach(e => throw e)

  /** A changed text, often cut off, and a place in it, mostly the end or in a name */
  private def next(random: Random): (String, Int) =
    val changed =
      random.nextInt(4) match
        case 0 =>
          withModels.next(random)
        case 1 =>
          // Only half-written
          val texts =
            if random.nextBoolean() then
              withUses
            else
              specs
          texts(random.nextInt(texts.size))
        case _ =>
          mutator.next(random)
    val cut =
      if random.nextInt(3) == 0 then
        changed.take(random.nextInt(changed.length + 1))
      else
        changed
    val text =
      random.nextInt(4) match
        case 0 =>
          s"${cut}."
        case 1 =>
          s"${cut} "
        case _ =>
          cut
    val offset =
      random.nextInt(8) match
        case 0 =>
          random.nextInt(text.length + 40) - 20
        case 1 | 2 =>
          random.nextInt(text.length + 1)
        case 3 | 4 | 5 =>
          val all   = TextMutator.tokensOf(text, isSql = false).filter(_.kind == "name")
          val uses  = usesIn(text)
          val names =
            if uses.nonEmpty && random.nextInt(4) > 0 then
              uses
            else
              all
          if names.isEmpty then
            text.length
          else
            val name = names(random.nextInt(names.size))
            name.start + random.nextInt(name.text.length + 1)
        case _ =>
          text.length
    text -> offset

  end next

  private val shrink: Shrink[(String, Int)] = Shrink { (text, offset) =>
    val lines = text.linesIterator.toIndexedSeq
    lines.indices.to(LazyList).map(i => lines.patch(i, Nil, 1).mkString("\n") -> offset) ++
      TextMutator
        .tokensOf(text, isSql = false)
        .to(LazyList)
        .map(t => (text.substring(0, t.start) + text.substring(t.end)) -> offset)
  }

  test("should answer an editor at any place of a changed .wv text") {
    val counts = Counts()
    fuzzGen("editor-changed", Gen(p => next(TextMutator.randomOf(p)))).withShrink(shrink) {
      (text, offset) =>
        ask(text, offset, counts)
    }
    info(s"editor-changed: ${counts}")
    // Fewer would mean that the answers are empty for the wrong reason
    counts.columns >= 50 shouldBe true
    counts.hovers >= 50 shouldBe true
    counts.definitions >= 3 shouldBe true
  }

  // Replay the saved texts, which don't depend on the generator above
  test("should answer an editor at any place of any text") {
    fuzzString("editor").withSeeds("model m = { from t }\nfrom m select id.") { text =>
      val counts = Counts()
      List(-1, 0, text.length / 2, text.length, text.length + 1).foreach(ask(text, _, counts))
    }
  }

  test("should answer an editor while a text is typed") {
    val counts = Counts()
    // Strings, comments, and blocks are open at some of these places
    TextMutator
      .specs(".wv", List("spec"), maxSize = 200)
      .foreach { text =>
        (0 to text.length by 3).foreach { n =>
          val typed = text.take(n)
          ask(typed, n, counts)
        }
      }
    info(s"typed texts: ${counts}")
    counts.inputs >= 3000 shouldBe true
  }

  test("should answer an editor for a deep text") {
    def ofDepth(n: Int) = List(
      s"select ${"(" * n}a",
      s"select ${"(" * n}a${")" * n}.",
      s"from t select ${"f(" * n}a${")" * n}",
      s"${"from { " * n}from t",
      s"from t select a${".b" * n}.",
      s"from t select a${" + 1" * n}"
    )
    for
      n    <- List(200, 5000)
      text <- ofDepth(n)
    do
      var error: Throwable = null
      val run: Runnable    =
        () =>
          try
            ask(text, text.length, Counts(), isDeepText = true)
          catch
            case e: Throwable =>
              error = e
      // As small as the stack of a server's thread
      val thread = Thread(null, run, "deep-text", 1024 * 1024)
      thread.setDaemon(true)
      thread.start()
      thread.join(20000)
      if thread.isAlive || error != null then
        fail(s"${n} levels of ${text.take(30)}...: ${Option(error).getOrElse("no answer")}")
  }

end EditorFuzzTest
