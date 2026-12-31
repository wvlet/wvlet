package wvlet.lang.compiler.analyzer

import wvlet.lang.model.expr.*

import java.util.regex.Pattern

/**
  * Renames the parameters of lambdas before other expressions are put into their bodies. Otherwise,
  * a column `x` put into `x -> x + n` for `n` would read the lambda's parameter
  */
private[compiler] object LambdaNames:

  // The lambdas in the text of a SQL template, such as `lambda x, y:`
  private val sqlLambda = Pattern.compile("(?i)\\blambda\\s+(\\w+(?:\\s*,\\s*\\w+)*)\\s*:")

  // Engines read the names in any case
  private def key(name: String): String = name.toLowerCase

  /** The names that `e` reads from outside, without those that its own lambdas bind */
  def freeNames(e: Expression): Set[String] =
    val bound = StructFields.nonReferences(e)
    e.traverseExpressions { case l: LambdaExpr =>
      val params = l.args.map(a => key(a.leafName)).toSet
      l.args.foreach(a => bound.put(a, a))
      l.body
        .traverseExpressions {
          case i: Identifier if params.contains(key(i.leafName)) =>
            bound.put(i, i)
        }
    }
    val names = Set.newBuilder[String]
    e.traverseExpressions {
      case i: Identifier if !bound.containsKey(i) =>
        names += key(i.leafName)
    }
    names.result()

  /** Whether `e` has a lambda, whose parameters may need other names */
  def hasLambda(e: Expression): Boolean =
    var found = false
    e.traverseExpressions {
      case _: LambdaExpr =>
        found = true
      case s: InterpolatedString if boundInTemplate(s).nonEmpty =>
        found = true
    }
    found

  /**
    * Gives new names to the lambda parameters in the way when the names `replaced` are replaced by
    * expressions that read the names `read`. To be applied from the innermost lambda
    */
  def renaming(replaced: Set[String], read: Set[String]): PartialFunction[Expression, Expression] =
    val replacedKeys = replaced.map(key)
    val taken        = read ++ replacedKeys

    {
      case l: LambdaExpr if l.args.exists(a => taken.contains(key(a.leafName))) =>
        val newNames = freshNames(l.args.map(_.leafName).filter(a => taken(key(a))), l, taken)
        val renamed  = l.copy(
          args = l.args.map(a => renameTo(newNames).applyOrElse(a, identity[Identifier])),
          body = rename(l.body, newNames)
        )
        renamed.copyMetadataFrom(l)
        renamed
      case s: InterpolatedString if boundInTemplate(s).exists(n => read.contains(key(n))) =>
        // `${x}` in `lambda x: x + ${x}` is the replaced name, not the lambda's
        val names = freshNames(
          boundInTemplate(s).filter(n => read.contains(key(n))).distinct,
          s,
          taken
        )
        val renamed = s.copy(parts =
          s.parts
            .map {
              case p: StringPart =>
                StringPart(renameText(p.value, names), p.span)
              case p =>
                rename(p, names -- replacedKeys)
            }
        )
        renamed.copyMetadataFrom(s)
        renamed
    }

  end renaming

  /** The parameters of lambdas in the text of a template with an expression after them */
  private def boundInTemplate(s: InterpolatedString): List[String] =
    s.parts
      .take(s.parts.lastIndexWhere(!_.isInstanceOf[StringPart]).max(0))
      .collect {
        case p: StringPart if p.value.toLowerCase.contains("lambda") =>
          val m     = sqlLambda.matcher(p.value)
          val names = List.newBuilder[String]
          while m.find() do
            names ++= m.group(1).split(",").map(_.trim)
          names.result()
      }
      .flatten

  /** New names for `names`, by their keys, that neither `e` nor `taken` has */
  private def freshNames(
      names: List[String],
      e: Expression,
      taken: Set[String]
  ): Map[String, String] =
    val used = Set.newBuilder[String]
    used ++= taken
    e.traverseExpressions {
      case i: Identifier =>
        used += key(i.leafName)
      case p: StringPart =>
        used ++= p.value.split("\\W+").map(key)
    }
    names
      .foldLeft((Map.empty[String, String], used.result())) { case ((renamed, used), name) =>
        val fresh = Iterator.from(1).map(i => s"${name}_${i}").find(n => !used(key(n))).get
        (renamed + (key(name) -> fresh), used + key(fresh))
      }
      ._1

  private def renameTo(names: Map[String, String]): PartialFunction[Identifier, Identifier] =
    case i if names.contains(key(i.leafName)) =>
      val renamed = UnquotedIdentifier(names(key(i.leafName)), i.span)
      renamed.copyMetadataFrom(i)
      renamed

  private def rename(e: Expression, names: Map[String, String]): Expression =
    val others = StructFields.nonReferences(e)
    e.transformUpExpression {
      case i: Identifier if !others.containsKey(i) && renameTo(names).isDefinedAt(i) =>
        renameTo(names)(i)
    }

  /** Renames words of SQL text, but not in quotes or after a dot */
  private def renameText(sql: String, names: Map[String, String]): String =
    val m   = Pattern.compile("'[^']*'|\"[^\"]*\"|\\.\\s*\\w+|\\w+").matcher(sql)
    val out = StringBuilder()
    var end = 0
    while m.find() do
      out ++= sql.substring(end, m.start())
      out ++= names.getOrElse(key(m.group()), m.group())
      end = m.end()
    out ++= sql.substring(end)
    out.result()

end LambdaNames
