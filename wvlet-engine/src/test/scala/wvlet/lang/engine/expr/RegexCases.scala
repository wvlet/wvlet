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
package wvlet.lang.engine.expr

/**
  * Calls of the regexp functions with their results in DuckDB, which EngineFunctionArgumentsTest
  * checks. [[RegexOptionsTest]] runs them on every platform, as the regex libraries differ
  */
object RegexCases:
  /** A call of `name` and its result: a string, boolean, list, or null. A null argument is NULL */
  case class Case(name: String, args: Seq[Any], expected: Any)

  private val nl = "a\nb"

  private def matches(s: String, p: String, options: String, expected: Any): Case = Case(
    "regexp_matches",
    Seq(s, p, options),
    expected
  )

  private def find(s: String, p: String, expected: Any): Case = Case(
    "regexp_matches",
    Seq(s, p),
    expected
  )

  val valid: Seq[Case] = Seq(
    // c and i: the last one wins
    matches("Clerk#1", "clerk", "i", true),
    matches("Clerk#1", "clerk", "c", false),
    matches("Clerk#1", "clerk", "", false),
    matches("Clerk#1", "clerk", "ic", false),
    matches("Clerk#1", "clerk", "ci", true),
    matches("Clerk#1", "clerk", " i ", true),
    matches("É", "é", "i", true),
    matches("É", "é", "c", false),
    matches("Σ", "ς", "i", true),
    matches("ß", "SS", "i", false),
    matches("a Clerk", "\\bclerk\\b", "i", true),
    matches("aClerk", "\\bclerk\\b", "i", false),
    matches("B", "[a-c]", "i", true),
    matches("AB", "(?:a)(b)", "i", true),
    // l: the pattern is text
    matches("a.c", "a.c", "l", true),
    matches("abc", "a.c", "l", false),
    matches("A.C", "a.c", "li", true),
    matches("A.C", "a.c", "l", false),
    matches("a(b", "(", "l", true),
    matches("x\\Ey", "\\E", "l", true),
    matches("x\\Qy\\E.", "\\Qy\\E.", "l", true),
    matches("a+b[c]{1}^$|*?-&#", "+b[c]{1}^$|*?-&#", "l", true),
    matches("É.", "é.", "li", true),
    matches("日本", "本", "l", true),
    // s, m, n, p, and c for a newline
    matches(nl, "a.b", "s", true),
    matches(nl, "a.b", "m", false),
    matches(nl, "a.b", "n", false),
    matches(nl, "a.b", "p", false),
    matches(nl, "a.b", "c", false),
    matches(nl, "a.b", "ms", true),
    matches(nl, "a.b", "sm", false),
    matches(nl, "A.B", "si", true),
    matches(nl, "a[^x]b", "m", true),
    matches(nl, "a\\sb", "m", true),
    matches(nl, "^b$", "m", false),
    matches(nl, "^b$", "s", false),
    matches(nl, "(?s)a.b", "m", true),
    matches("a\rb", "a.b", "m", true),
    matches("a b", "a.b", "m", true),
    matches("a\u0085b", "a.b", "c", true),
    Case("regexp_matches", Seq(nl, "a.b"), false),
    Case("regexp_matches", Seq("a\rb", "a.b"), true),
    Case("regexp_matches", Seq(null, "a", "i"), null),
    Case("regexp_matches", Seq("a", null, "i"), null),
    // regexp_replace takes g too
    Case("regexp_replace", Seq("aAaA", "a", "x"), "xAaA"),
    Case("regexp_replace", Seq("aAaA", "a", "x", "c"), "xAaA"),
    Case("regexp_replace", Seq("aAaA", "a", "x", "i"), "xAaA"),
    Case("regexp_replace", Seq("AaaA", "a", "x", "i"), "xaaA"),
    Case("regexp_replace", Seq("aAaA", "a", "x", "g"), "xAxA"),
    Case("regexp_replace", Seq("aAaA", "a", "x", "gi"), "xxxx"),
    Case("regexp_replace", Seq("aAaA", "a", "x", "ig"), "xxxx"),
    Case("regexp_replace", Seq("a.c abc", "a.c", "x", "gl"), "x abc"),
    Case("regexp_replace", Seq("a.c abc", "a.c", "x", "g"), "x x"),
    Case("regexp_replace", Seq("a\nb a-b", "a.b", "x", "g"), "a\nb x"),
    Case("regexp_replace", Seq("a\nb a-b", "a.b", "x", "gs"), "x x"),
    Case("regexp_replace", Seq("aBc", "(b)", "[\\1]", "i"), "a[B]c"),
    // regexp_extract takes options without a group too
    Case("regexp_extract", Seq("ABC", "a(b)c", 1L, "i"), "B"),
    Case("regexp_extract", Seq("ABC", "a(b)c", 0L, "i"), "ABC"),
    Case("regexp_extract", Seq("ABC", "a(b)c", 0L, "c"), ""),
    Case("regexp_extract", Seq("ABC", "a(b)c", "i"), "ABC"),
    Case("regexp_extract", Seq("ABC", "a(b)c", "c"), ""),
    Case("regexp_extract", Seq("abc a.c", "a.c", 0L, "l"), "a.c"),
    Case("regexp_extract", Seq(nl, "a.b", 0L, "s"), nl),
    Case("regexp_extract", Seq(nl, "a.b", 0L, "m"), ""),
    Case("regexp_extract", Seq("abc", "a(b)c", 1L), "b"),
    Case("regexp_extract", Seq("😀É!", "é", "i"), "É"),
    Case("regexp_extract_all", Seq("AbaB", "a(b)", 1L, "i"), Seq("b", "B")),
    Case("regexp_extract_all", Seq("AbaB", "a(b)", 1L, "c"), Nil),
    Case("regexp_extract_all", Seq("a.b.", ".", 0L, "l"), Seq(".", ".")),
    Case("regexp_split_to_array", Seq("aXbxc", "x", "i"), Seq("a", "b", "c")),
    Case("regexp_split_to_array", Seq("aXbxc", "x", "c"), Seq("aXb", "c")),
    Case("regexp_split_to_array", Seq("a.bxc", ".", "l"), Seq("a", "bxc")),
    // $ is the end of the text, and of a line under the flag m
    find("a\n", "a$", false),
    find("a", "a$", true),
    find("a\n", "a$|b", false),
    find("a\nb", "a$\\nb", false),
    find("a\nb", "(?m)a$\\nb", true),
    find("\n", "^$", false),
    find("", "^$", true),
    find("a\r", "a$", false),
    find("a\r", "(?m)a$", false),
    find("a\n", "a\\z", false),
    find("a\n", "(?:a$)", false),
    find("a\n", "(a$)|(b)", false),
    find("a", "a$$", true),
    find("a", "a$*", true),
    find("a", "a$?", true),
    find("a", "a$+", true),
    matches("a\n", "a$", "s", false),
    matches("a\n", "A$", "i", false),
    matches("a\n", "a$", "m", false),
    // Text, escapes, and classes
    matches("a$", "a$", "l", true),
    find("a$", "a\\$", true),
    find("a\n", "a\\$", false),
    find("a\\", "a\\\\$", true),
    find("a\\\n", "a\\\\$", false),
    find("a$", "a\\Q$\\E", true),
    find("a$", "\\Qa$", true),
    find("a", "\\Qa\\E$", true),
    find("$\n", "\\Q$\\E$", false),
    find("\\$", "\\Q\\$\\E$", true),
    find("a$", "a[$]", true),
    find("a\n", "a[$]", false),
    find("]", "[]$]", true),
    find("$", "[^]$]", false),
    find("$", "[\\]$]", true),
    find("[", "[a[$]", true),
    find("a\n", "[a[$]$", false),
    find("$]", "[[$]]", true),
    find("a", "[[$]]", false),
    find("b", "[a&&b]", true),
    find("&", "[a&&b]", true),
    find("a", "[[:alpha:]$]", true),
    find("$", "[[:alpha:]$]", true),
    find("[", "[[:alpha:]$]", false),
    find("A", "[[:^lower:]]", true),
    find("a", "[[:^lower:]]", false),
    find(":", "[[:foo]", true),
    find("A", "(?i)[[:lower:]]", true),
    matches("a", "[[:^lower:]]", "i", false),
    find("a", "(?i)[[:^lower:]]", false),
    find("A", "(?i)[[:^lower:]]", false),
    find("1", "(?i)[[:^lower:]]", true),
    find("k", "(?i)[[:^alpha:]]", false),
    find("s", "(?i)[[:^alpha:]]", false),
    matches("\u212a", "[[:^alpha:]]", "i", false),
    matches("\u212a", "[[:alpha:]]", "i", true),
    find("a", "(?m)a$?", true),
    find("a", "(?m)a$*", true),
    // Inline flags and groups
    find("a\n", "(?m)a$", true),
    find("a\n", "(?m:a$)", true),
    find("a\n", "(?m:a)$", false),
    find("a\n", "((?m)a)$", false),
    find("a\n", "(?m)(?-m)a$", false),
    find("a\n", "(?m)(?:a$)", true),
    find("a\n", "(?m)(?:(?-m)b|a)$", true),
    find("b\n", "(?m)(a|(?-m)b)$", true),
    find("b\n", "(a(?m)|b$)", true),
    find("a\n", "(?m)a$|b", true),
    find("a\n", "((?m)b|c)|a$", false),
    find("a\n", "(?im)A$", true),
    find("a\n", "(?i)A$", false),
    Case("regexp_extract_all", Seq("a\n", "a$|b", 0L), Nil),
    Case("regexp_extract", Seq("a\n", "a$", 0L), ""),
    Case("regexp_replace", Seq("a\n", "$", "x"), "a\nx"),
    Case("regexp_replace", Seq("a\n", "$", "x", "g"), "a\nx"),
    Case("regexp_replace", Seq("a\nb\n", "(?m)$", "x", "g"), "ax\nbx\nx"),
    Case("regexp_split_to_array", Seq("ab", "$"), Seq("ab", "")),
    Case("regexp_split_to_array", Seq("a\n", "$"), Seq("a\n", "")),
    Case("regexp_split_to_array", Seq("aXbc", "X|$"), Seq("a", "bc", "")),
    Case("regexp_split_to_array", Seq("a\nb\n", "(?m)$"), Seq("a", "\n", "b", "\n")),
    Case("regexp_split_to_array", Seq("a1b", "\\b"), Seq("a", "1b", "")),
    Case("regexp_split_to_array", Seq("ab", "^"), Seq("a", "b")),
    Case("regexp_split_to_array", Seq("aab", "^a"), Seq("", "ab")),
    Case("regexp_split_to_array", Seq("XaX", "X"), Seq("", "a", "")),
    Case("regexp_split_to_array", Seq("aXX", "X*"), Seq("a", "", "")),
    Case("regexp_split_to_array", Seq("abc", "b*"), Seq("a", "", "c")),
    Case("regexp_split_to_array", Seq("baac", "a*"), Seq("b", "", "c")),
    Case("regexp_split_to_array", Seq("😀a", ""), Seq("😀", "a")),
    Case("regexp_split_to_array", Seq("", "$"), Seq("")),
    Case("regexp_split_to_array", Seq("", ""), Nil),
    Case("regexp_split_to_array", Seq("", "(?m)"), Seq("")),
    Case("regexp_split_to_array", Seq("", "", "i"), Nil),
    Case("regexp_split_to_array", Seq("", "", "l"), Nil),
    Case("regexp_split_to_array", Seq("", "x*", "i"), Seq("")),
    Case("regexp_extract_all", Seq("😀a", "", 0L), Seq("", "", "")),
    Case("regexp_extract_all", Seq("abc", "b*", 0L), Seq("", "b", "", "")),
    Case("regexp_extract_all", Seq("ab", "^a|b", 0L), Seq("a", "b")),
    Case("regexp_extract_all", Seq("aab", "^a", 0L), Seq("a")),
    // The replacement
    Case("regexp_replace", Seq("abc", "b", "$"), "a$c"),
    Case("regexp_replace", Seq("abc", "b", "$", "g"), "a$c"),
    Case("regexp_replace", Seq("abc", "(b)", "$1"), "a$1c"),
    Case("regexp_replace", Seq("abc", "b", "${1}$&$$"), "a${1}$&$$c"),
    Case("regexp_replace", Seq("abc", "(b)", "[\\0]"), "a[b]c"),
    Case("regexp_replace", Seq("abc", "(b)", "\\\\"), "a\\c"),
    Case("regexp_replace", Seq("abc", "(b)", "\\\\1"), "a\\1c"),
    Case("regexp_replace", Seq("abc", "(b)", "\\11"), "ab1c"),
    Case("regexp_replace", Seq("abc", "(((((((((b)))))))))", "\\9"), "abc"),
    Case("regexp_replace", Seq("abab", "(a)(b)", "\\2\\1\\0", "g"), "baabbaab"),
    Case("regexp_replace", Seq("abc", "(x)?b", "[\\1]"), "a[]c"),
    Case("regexp_replace", Seq("abc", "b", "\\0\\0", "gl"), "abbc"),
    Case("regexp_replace", Seq("abc", "b", null), null),
    Case("regexp_replace", Seq(null, "b", "\\1"), null),
    // Empty matches
    Case("regexp_replace", Seq("abc", "b*", "-", "g"), "-a-c-"),
    Case("regexp_replace", Seq("baac", "a*", "-", "g"), "-b-c-"),
    Case("regexp_replace", Seq("aab", "a*?", "-", "g"), "-a-a-b-"),
    Case("regexp_replace", Seq("abc", "b*", "-"), "-abc"),
    Case("regexp_replace", Seq("", "", "-", "g"), "-"),
    Case("regexp_replace", Seq("😀a", "", "-", "g"), "-😀-a-")
  )

  /** Calls that fail. DuckDB rejects the replacement of some also when nothing matches */
  val failing: Seq[(String, Seq[Any])] = Seq(
    "regexp_replace" -> Seq("abc", "(b)", "\\2"),
    "regexp_replace" -> Seq("xyz", "(b)", "\\2"),
    "regexp_replace" -> Seq("abc", "(b)", "\\2", "g"),
    "regexp_replace" -> Seq("abc", "b", "\\1", "l"),
    "regexp_replace" -> Seq("abc", "b", "\\"),
    "regexp_replace" -> Seq("abc", "b", "x\\n"),
    "regexp_replace" -> Seq("xyz", "b", "x\\n"),
    "regexp_replace" -> Seq("abc", "b", "\\$"),
    "regexp_matches" -> Seq("a", "[[:foo:]]"),
    "regexp_matches" -> Seq("a", "(?x)a"),
    "regexp_matches" -> Seq("a", "[$"),
    "regexp_matches" -> Seq("a", "(a$")
  )

  /** The calls of each function with options, as arguments before them, and SQL for its options */
  val withOptions: Seq[(String, Seq[Any])] = Seq(
    "regexp_matches"        -> Seq("ABC", "abc"),
    "regexp_replace"        -> Seq("ABC", "abc", "x"),
    "regexp_extract"        -> Seq("ABC", "abc", 0L),
    "regexp_extract"        -> Seq("ABC", "abc"),
    "regexp_extract_all"    -> Seq("ABC", "abc", 0L),
    "regexp_split_to_array" -> Seq("ABC", "abc")
  )

  /** Options every function rejects */
  val invalidOptions: Seq[String] = Seq("x", "I", "iz", "1")

end RegexCases
