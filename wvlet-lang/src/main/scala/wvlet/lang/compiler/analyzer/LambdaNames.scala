package wvlet.lang.compiler.analyzer

import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.LogicalPlan

import java.util.regex.Pattern

/**
  * Renames the parameters of lambdas before other expressions are put into their bodies. Otherwise,
  * a column `x` put into `x -> x + n` for `n` would read the lambda's parameter
  */
private[compiler] object LambdaNames:

  /** The name of a def's receiver, as [[This]] isn't an identifier */
  val Receiver = "this"

  // A lambda in the text of a SQL template, such as `lambda x, y:`
  private val sqlLambda = Pattern.compile("(?i)lambda\\s+(\\w+(?:\\s*,\\s*\\w+)*)\\s*:")

  // Engines read the names in any case
  private def key(name: String): String = name.toLowerCase

  /** Visits the expressions in subqueries too, some of them twice */
  private def visit(e: Expression)(f: PartialFunction[Expression, Unit]): Unit =
    e.traverseExpressions(f)
    e.traversePlan { case p: LogicalPlan =>
      p.childExpressions.foreach(_.traverseExpressions(f))
    }

  /** The names that `e` reads from outside, without those that its own lambdas bind */
  def freeNames(e: Expression): Set[String] =
    val bound = StructFields.nonReferences(e)
    visit(e) { case l: LambdaExpr =>
      val params = l.args.map(a => key(a.leafName)).toSet
      visit(l.body) {
        case i: Identifier if params.contains(key(i.leafName)) =>
          bound.put(i, i)
      }
    }
    val names = Set.newBuilder[String]
    visit(e) {
      case i: Identifier if !bound.containsKey(i) =>
        names += key(i.leafName)
      case s: InterpolatedString if RawSQLUse.isRawSQL(s) =>
        names ++= wordsOf(s)
    }
    names.result()

  /** Whether `e` has a lambda, whose parameters may need other names */
  def hasLambda(e: Expression): Boolean =
    var found = false
    visit(e) {
      case _: LambdaExpr =>
        found = true
      case s: InterpolatedString if textLambda(s).isDefined =>
        found = true
    }
    found

  /**
    * Gives new names to the lambda parameters in the way when `values` replace the names in a body.
    * To be applied from the innermost lambda, before the replacement
    * @param values
    *   the replaced names, and the names that their values read
    * @param byName
    *   the replaced names that a lambda's own parameter would be taken for
    */
  def renaming(
      values: Map[String, () => Set[String]],
      byName: Set[String]
  ): PartialFunction[Expression, Expression] =
    // The names that the values put into `body` read
    def readIn(body: List[Expression], own: Set[String]): Set[String] =
      val replaced = Set.newBuilder[String]
      body.foreach { e =>
        val others = StructFields.nonReferences(e)
        visit(e) {
          case i: Identifier if !own.contains(i.leafName) && !others.containsKey(i) =>
            replaced += i.leafName
          case _: This =>
            replaced += Receiver
        }
      }
      replaced.result().flatMap(n => values.get(n).map(_())).flatten

    def clashing(l: LambdaExpr): Map[String, String] =
      val params = l.args.map(_.leafName)
      val read   = readIn(List(l.body), params.toSet)
      freshNames(params.filter(p => byName.contains(p) || read.contains(key(p))), l, read)

    def clashingInText(s: InterpolatedString): Map[String, String] = textLambda(s)
      .map { case (names, after) =>
        val read = readIn(after, Set.empty)
        freshNames(names.filter(n => read.contains(key(n))), s, read)
      }
      .getOrElse(Map.empty)

    Function.unlift {
      case l: LambdaExpr =>
        Option(clashing(l))
          .filter(_.nonEmpty)
          .map { names =>
            val renamed = l.copy(
              args = l.args.map(renamedTo(_, names)),
              body = rename(l.body, names, values.keySet -- l.args.map(_.leafName))
            )
            renamed.copyMetadataFrom(l)
            renamed
          }
      case s: InterpolatedString =>
        Option(clashingInText(s))
          .filter(_.nonEmpty)
          .map(names =>
            renameTemplate(s, SqlText(names, Set.empty), rename(_, names, values.keySet))
          )
      case _ =>
        None
    }

  end renaming

  /**
    * The parameters of the lambdas in the text of a template, and the expressions after the first
    */
  private def textLambda(s: InterpolatedString): Option[(List[String], List[Expression])] =
    val names =
      s.parts
        .collect {
          case p: StringPart if RawSQLUse.isRawSQL(s) && p.value.toLowerCase.contains("lambda") =>
            val m     = sqlLambda.matcher(p.value)
            val names = List.newBuilder[String]
            while m.find() do
              names ++= paramsOf(m.group(1))
            names.result()
        }
        .flatten
        .distinct
    val after = s
      .parts
      .dropWhile {
        case p: StringPart =>
          !sqlLambda.matcher(p.value).find()
        case _ =>
          true
      }
      .filterNot(_.isInstanceOf[StringPart])
    Option.when(names.nonEmpty && after.nonEmpty)(names -> after)

  private def paramsOf(list: String): List[String] = list.split(",").map(_.trim).toList

  private def wordsOf(s: InterpolatedString): List[String] =
    s.parts
      .collect { case p: StringPart =>
        p.value.split("\\W+").toList.map(key)
      }
      .flatten

  /** New names for `names`, by their keys, that neither `e` nor `taken` has */
  private def freshNames(
      names: List[String],
      e: Expression,
      taken: Set[String]
  ): Map[String, String] =
    if names.isEmpty then
      Map.empty
    else
      val used = Set.newBuilder[String]
      used ++= taken
      visit(e) {
        case i: Identifier =>
          used += key(i.leafName)
        case l: LambdaExpr =>
          used ++= l.args.map(a => key(a.leafName))
        case s: InterpolatedString =>
          used ++= wordsOf(s)
      }
      names
        .foldLeft((Map.empty[String, String], used.result())) { case ((renamed, used), name) =>
          val fresh = Iterator.from(1).map(i => s"${name}_${i}").find(n => !used(key(n))).get
          (renamed + (key(name) -> fresh), used + key(fresh))
        }
        ._1

  private def renamedTo(i: Identifier, names: Map[String, String]): Identifier = names
    .get(key(i.leafName))
    .map { name =>
      val renamed = UnquotedIdentifier(name, i.span)
      renamed.copyMetadataFrom(i)
      renamed
    }
    .getOrElse(i)

  /** @param replaced the names that a value replaces later, which aren't the lambda's */
  private def rename(e: Expression, names: Map[String, String], replaced: Set[String]): Expression =
    val others = StructFields.nonReferences(e)
    e.transformUpExpression {
      case i: Identifier if !others.containsKey(i) && !replaced.contains(i.leafName) =>
        renamedTo(i, names)
      case s: InterpolatedString if RawSQLUse.isRawSQL(s) =>
        renameTemplate(s, SqlText(names, names.keySet), identity)
    }

  private def renameTemplate(
      s: InterpolatedString,
      text: SqlText,
      renamePart: Expression => Expression
  ): InterpolatedString =
    val renamed = s.copy(parts =
      s.parts
        .map {
          case p: StringPart =>
            StringPart(text.rename(p.value), p.span)
          case p if text.hasNames =>
            renamePart(p)
          case p =>
            p
        }
    )
    renamed.copyMetadataFrom(s)
    renamed

  /**
    * Renames references in the text of a template, whose parts are given in order
    * @param inScope
    *   the names that are bound from the start. The others are from the lambda that has them
    */
  private class SqlText(names: Map[String, String], private var inScope: Set[String]):
    private var quote: Option[Char] = None

    def hasNames: Boolean = inScope.nonEmpty

    private def isWord(c: Char): Boolean = c.isLetterOrDigit || c == '_' || c == '$'

    def rename(sql: String): String =
      val out = StringBuilder()
      val m   = sqlLambda.matcher(sql)

      /** Whether the word is a field, a type, a function, or the name of an argument */
      def isOtherName(start: Int, end: Int): Boolean =
        val before = sql.substring(0, start).stripTrailing()
        val after  = sql.substring(end).stripLeading()
        val isKey  =
          after.startsWith(":") && !after.startsWith("::") &&
            (before.endsWith("{") || before.endsWith(","))
        isKey || before.endsWith(".") || before.endsWith("::") || after.startsWith("(") ||
        after.startsWith(":=") || after.startsWith("=>") ||
        key(before).split("[^\\w$]").lastOption.contains("as")

      var i = 0
      while i < sql.length do
        val c = sql.charAt(i)
        if quote.isDefined || !isWord(c) then
          if quote.contains(c) then
            quote = None
          else if quote.isEmpty && (c == '\'' || c == '"') then
            quote = Some(c)
          out += c
          i += 1
        else if m.region(i, sql.length).lookingAt() then
          val params = paramsOf(m.group(1))
          inScope ++= params.map(key).filter(names.contains)
          out ++= sql.substring(i, m.start(1))
          out ++= params.map(p => names.getOrElse(key(p), p)).mkString(", ")
          out ++= sql.substring(m.end(1), m.end())
          i = m.end()
        else
          val end =
            sql.indexWhere(!isWord(_), i) match
              case -1 =>
                sql.length
              case n =>
                n
          val word = sql.substring(i, end)
          out ++=
            names
              .get(key(word))
              .filter(_ => inScope.contains(key(word)) && !isOtherName(i, end))
              .getOrElse(word)
          i = end
      end while
      out.result()

    end rename

  end SqlText

end LambdaNames
