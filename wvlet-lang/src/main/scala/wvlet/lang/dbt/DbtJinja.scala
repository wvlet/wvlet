package wvlet.lang.dbt

import scala.collection.immutable.ListMap
import scala.collection.mutable

/**
  * A construct the Jinja subset of [[DbtJinja]] can't render, with its 1-based line in the template
  */
class DbtUnsupportedException(val construct: String, val line: Int)
    extends Exception(s"line ${line}: ${construct}")

/** A relation that renders as its name: the result of `ref()`, `source()`, and `this` */
case class DbtRelation(name: String):
  override def toString: String = name

/** A name that is defined but can't be rendered, such as `this` outside `is_incremental()` */
case class DbtUnavailable(description: String)

/** A callable Jinja value: a built-in, a macro, or a bound string method */
case class DbtFunction(name: String, call: (List[Any], ListMap[String, Any], Int) => Any)

/**
  * The Jinja subset that dbt models use: `{{ expr }}`, `{# comments #}`, whitespace control, and
  * `{% if %}`, `{% for %}`, `{% set %}`, and `{% macro %}` statements. Expressions cover literals,
  * lists, dicts, attribute and index access, calls with keyword arguments, arithmetic, comparisons,
  * `and`/`or`/`not`, `~`, `x if c else y`, `is` tests, and common filters. Anything else throws
  * [[DbtUnsupportedException]], so the caller can leave a TODO instead of a wrong query.
  */
object DbtJinja:

  // ---------------------------------------------------------------------------------------------
  // Template AST

  sealed trait Node
  case class Text(text: String)                                                    extends Node
  case class Output(expr: Expr, line: Int)                                         extends Node
  case class If(branches: List[(Expr, List[Node])], orElse: List[Node], line: Int) extends Node
  case class For(targets: List[String], iter: Expr, body: List[Node], orElse: List[Node], line: Int)
      extends Node

  case class SetVar(targets: List[String], expr: Expr, line: Int) extends Node
  case class MacroDef(
      name: String,
      params: List[(String, Option[Expr])],
      body: List[Node],
      line: Int
  ) extends Node

  sealed trait Expr
  case class Lit(value: Any)                                                   extends Expr
  case class Name(name: String)                                                extends Expr
  case class ListE(items: List[Expr])                                          extends Expr
  case class DictE(items: List[(Expr, Expr)])                                  extends Expr
  case class Attr(obj: Expr, name: String)                                     extends Expr
  case class Index(obj: Expr, index: Expr)                                     extends Expr
  case class Call(fn: Expr, args: List[Expr], kwargs: List[(String, Expr)])    extends Expr
  case class Filter(e: Expr, name: String, args: List[Expr])                   extends Expr
  case class Unary(op: String, e: Expr)                                        extends Expr
  case class Bin(op: String, left: Expr, right: Expr)                          extends Expr
  case class Cond(ifTrue: Expr, cond: Expr, ifFalse: Expr)                     extends Expr
  case class IsTest(e: Expr, test: String, args: List[Expr], negated: Boolean) extends Expr

  /** True if the expression calls `is_incremental()` */
  def callsIsIncremental(e: Expr): Boolean =
    e match
      case Call(Name("is_incremental"), _, _) =>
        true
      case Unary(_, x) =>
        callsIsIncremental(x)
      case Bin(_, l, r) =>
        callsIsIncremental(l) || callsIsIncremental(r)
      case Cond(a, b, c) =>
        callsIsIncremental(a) || callsIsIncremental(b) || callsIsIncremental(c)
      case _ =>
        false

  // ---------------------------------------------------------------------------------------------
  // Tokenizer

  private sealed trait Tok:
    def line: Int

  private case class TText(text: String, line: Int) extends Tok
  private case class TExpr(code: String, line: Int) extends Tok
  private case class TStmt(code: String, line: Int) extends Tok

  private def lineAt(s: String, idx: Int): Int =
    var n = 1
    var i = 0
    while i < idx && i < s.length do
      if s.charAt(i) == '\n' then
        n += 1
      i += 1
    n

  /** Find `close` at or after `from`, skipping quoted strings */
  private def findClose(s: String, from: Int, close: String, line: Int): Int =
    var i     = from
    var quote = 0.toChar
    while i < s.length do
      val c = s.charAt(i)
      if quote != 0 then
        if c == '\\' then
          i += 1
        else if c == quote then
          quote = 0
      else if c == '\'' || c == '"' then
        quote = c
      else if s.startsWith(close, i) then
        return i
      i += 1
    throw DbtUnsupportedException(s"unclosed `${close.reverse.replace("}", "{")}` tag", line)

  private def tokenize(src: String): List[Tok] =
    val toks      = List.newBuilder[Tok]
    var i         = 0
    var textStart = 0
    var trimNext  = false

    def flushText(end: Int, trimRight: Boolean): Unit =
      var t = src.substring(textStart, end)
      if trimNext then
        t = t.dropWhile(_.isWhitespace)
      if trimRight then
        t = t.reverse.dropWhile(_.isWhitespace).reverse
      if t.nonEmpty then
        toks += TText(t, lineAt(src, textStart))

    while i < src.length do
      if src.startsWith("{{", i) || src.startsWith("{%", i) || src.startsWith("{#", i) then
        val kind     = src.charAt(i + 1)
        val trimLeft = i + 2 < src.length && src.charAt(i + 2) == '-'
        val line     = lineAt(src, i)
        flushText(i, trimLeft)
        val bodyStart =
          i + 2 + (
            if trimLeft then
              1
            else
              0
          )
        val closeTag =
          kind match
            case '{' =>
              "}}"
            case '%' =>
              "%}"
            case _ =>
              "#}"
        val close =
          if kind == '#' then
            val c = src.indexOf("#}", bodyStart)
            if c < 0 then
              throw DbtUnsupportedException("unclosed `{#` comment", line)
            c
          else
            findClose(src, bodyStart, closeTag, line)
        val trimRight = close > bodyStart && src.charAt(close - 1) == '-'
        val code      =
          src
            .substring(
              bodyStart,
              if trimRight then
                close - 1
              else
                close
            )
            .trim
        kind match
          case '{' =>
            toks += TExpr(code, line)
          case '%' =>
            toks += TStmt(code, line)
          case _ =>
        i = close + 2
        textStart = i
        trimNext = trimRight
      else
        i += 1
    end while
    flushText(src.length, trimRight = false)
    toks.result()

  end tokenize

  // ---------------------------------------------------------------------------------------------
  // Template parser

  /** Parse a template into nodes */
  def parse(src: String): List[Node] =
    val toks = tokenize(src).toIndexedSeq
    var pos  = 0

    def stmtWord(code: String): String = code.takeWhile(c => c.isLetterOrDigit || c == '_')

    // Parse nodes until a statement whose first word is in `ends`; returns (nodes, end statement)
    def parseUntil(ends: Set[String], openLine: Int, opener: String): (List[Node], Option[TStmt]) =
      val nodes = List.newBuilder[Node]
      var end   = Option.empty[TStmt]
      while end.isEmpty && pos < toks.length do
        toks(pos) match
          case TText(t, _) =>
            nodes += Text(t)
            pos += 1
          case TExpr(code, line) =>
            nodes += Output(ExprParser(code, line).parseAll(), line)
            pos += 1
          case s @ TStmt(code, line) =>
            val word = stmtWord(code)
            if ends.contains(word) then
              end = Some(s)
              pos += 1
            else
              pos += 1
              nodes += parseStatement(word, code.substring(word.length).trim, line)
      if end.isEmpty && ends.nonEmpty then
        throw DbtUnsupportedException(s"`{% ${opener} %}` without `{% end${opener} %}`", openLine)
      (nodes.result(), end)

    def parseStatement(word: String, rest: String, line: Int): Node =
      word match
        case "if" =>
          val branches = List.newBuilder[(Expr, List[Node])]
          var cond     = ExprParser(rest, line).parseAll()
          var orElse   = List.empty[Node]
          var done     = false
          while !done do
            val (body, end) = parseUntil(Set("elif", "else", "endif"), line, "if")
            branches += cond -> body
            val endCode = end.get.code
            stmtWord(endCode) match
              case "elif" =>
                cond = ExprParser(endCode.substring(4).trim, end.get.line).parseAll()
              case "else" =>
                orElse = parseUntil(Set("endif"), line, "if")._1
                done = true
              case _ =>
                done = true
          If(branches.result(), orElse, line)
        case "for" =>
          val inIdx = rest.indexOf(" in ")
          if inIdx < 0 then
            throw DbtUnsupportedException(s"`{% for ${rest} %}`", line)
          val targets     = rest.substring(0, inIdx).split(",").map(_.trim).toList
          val iter        = ExprParser(rest.substring(inIdx + 4).trim, line).parseAll()
          val (body, end) = parseUntil(Set("else", "endfor"), line, "for")
          val orElse      =
            if end.exists(e => stmtWord(e.code) == "else") then
              parseUntil(Set("endfor"), line, "for")._1
            else
              Nil
          For(targets, iter, body, orElse, line)
        case "set" =>
          val eq = rest.indexOf('=')
          if eq < 0 then
            throw DbtUnsupportedException("`{% set %}` block", line)
          val targets = rest.substring(0, eq).split(",").map(_.trim).toList
          SetVar(targets, ExprParser(rest.substring(eq + 1).trim, line).parseAll(), line)
        case "macro" =>
          val open = rest.indexOf('(')
          if open < 0 || !rest.endsWith(")") then
            throw DbtUnsupportedException(s"`{% macro ${rest} %}`", line)
          val name   = rest.substring(0, open).trim
          val params = ExprParser(rest.substring(open), line).parseParams()
          val body   = parseUntil(Set("endmacro"), line, "macro")._1
          MacroDef(name, params, body, line)
        case other =>
          throw DbtUnsupportedException(s"`{% ${other} %}` statement", line)

    val (nodes, _) = parseUntil(Set.empty, 1, "")
    nodes

  end parse

  // ---------------------------------------------------------------------------------------------
  // Expression parser

  private enum ET:
    case NameT(s: String)
    case StrT(s: String)
    case NumT(v: Any)
    case OpT(s: String)

  import ET.*

  private class ExprParser(code: String, line: Int):
    private val toks: IndexedSeq[ET] = lex()
    private var pos                  = 0

    private def unsupported(msg: String): Nothing = throw DbtUnsupportedException(msg, line)

    private def lex(): IndexedSeq[ET] =
      val b   = IndexedSeq.newBuilder[ET]
      var i   = 0
      val ops = List(
        "//",
        "**",
        "==",
        "!=",
        "<=",
        ">=",
        "(",
        ")",
        "[",
        "]",
        "{",
        "}",
        ",",
        ":",
        ".",
        "|",
        "~",
        "+",
        "-",
        "*",
        "/",
        "%",
        "<",
        ">",
        "="
      )
      while i < code.length do
        val c = code.charAt(i)
        if c.isWhitespace then
          i += 1
        else if c.isLetter || c == '_' then
          val start = i
          while i < code.length && (code.charAt(i).isLetterOrDigit || code.charAt(i) == '_') do
            i += 1
          b += NameT(code.substring(start, i))
        else if c.isDigit then
          val start = i
          while i < code.length && (code.charAt(i).isDigit || code.charAt(i) == '.') do
            i += 1
          val s = code.substring(start, i)
          b +=
            NumT(
              if s.contains('.') then
                s.toDouble
              else
                s.toLong
            )
        else if c == '\'' || c == '"' then
          val sb = StringBuilder()
          i += 1
          while i < code.length && code.charAt(i) != c do
            if code.charAt(i) == '\\' && i + 1 < code.length then
              code.charAt(i + 1) match
                case 'n' =>
                  sb += '\n'
                case 't' =>
                  sb += '\t'
                case other =>
                  sb += other
              i += 2
            else
              sb += code.charAt(i)
              i += 1
          if i >= code.length then
            unsupported(s"unterminated string in `${code}`")
          i += 1
          b += StrT(sb.result())
        else
          ops.find(code.startsWith(_, i)) match
            case Some(op) =>
              b += OpT(op)
              i += op.length
            case None =>
              unsupported(s"`${c}` in `${code}`")
        end if
      end while
      b.result()

    end lex

    private def peek: Option[ET] = toks.lift(pos)

    private def isOp(s: String): Boolean   = peek.contains(OpT(s))
    private def isName(s: String): Boolean = peek.contains(NameT(s))

    private def expectOp(s: String): Unit =
      if !isOp(s) then
        unsupported(s"expected `${s}` in `${code}`")
      pos += 1

    def parseAll(): Expr =
      val e = expr()
      if pos < toks.length then
        unsupported(s"`${code}`")
      e

    /** Parse `(a, b=default)` of a macro definition */
    def parseParams(): List[(String, Option[Expr])] =
      expectOp("(")
      val params = List.newBuilder[(String, Option[Expr])]
      while !isOp(")") do
        peek match
          case Some(NameT(n)) =>
            pos += 1
            val default =
              if isOp("=") then
                pos += 1
                Some(expr())
              else
                None
            params += n -> default
            if isOp(",") then
              pos += 1
          case _ =>
            unsupported(s"macro parameters `${code}`")
      expectOp(")")
      params.result()

    private def expr(): Expr =
      val e = orExpr()
      if isName("if") then
        pos += 1
        val cond   = orExpr()
        val orElse =
          if isName("else") then
            pos += 1
            expr()
          else
            Lit("")
        Cond(e, cond, orElse)
      else
        e

    private def orExpr(): Expr =
      var e = andExpr()
      while isName("or") do
        pos += 1
        e = Bin("or", e, andExpr())
      e

    private def andExpr(): Expr =
      var e = notExpr()
      while isName("and") do
        pos += 1
        e = Bin("and", e, notExpr())
      e

    private def notExpr(): Expr =
      if isName("not") then
        pos += 1
        Unary("not", notExpr())
      else
        compare()

    private def compare(): Expr =
      var e    = concat()
      var done = false
      while !done do
        peek match
          case Some(OpT(op @ ("==" | "!=" | "<" | ">" | "<=" | ">="))) =>
            pos += 1
            e = Bin(op, e, concat())
          case Some(NameT("in")) =>
            pos += 1
            e = Bin("in", e, concat())
          case Some(NameT("not")) if toks.lift(pos + 1).contains(NameT("in")) =>
            pos += 2
            e = Unary("not", Bin("in", e, concat()))
          case Some(NameT("is")) =>
            pos += 1
            val negated =
              if isName("not") then
                pos += 1
                true
              else
                false
            val test =
              peek match
                case Some(NameT(n)) =>
                  pos += 1
                  n
                case _ =>
                  unsupported(s"`is` test in `${code}`")
            e = IsTest(e, test, Nil, negated)
          case _ =>
            done = true
      e

    end compare

    private def concat(): Expr =
      var e = additive()
      while isOp("~") do
        pos += 1
        e = Bin("~", e, additive())
      e

    private def additive(): Expr =
      var e = multiplicative()
      while isOp("+") || isOp("-") do
        val op = peek.get.asInstanceOf[OpT].s
        pos += 1
        e = Bin(op, e, multiplicative())
      e

    private def multiplicative(): Expr =
      var e = unary()
      while isOp("*") || isOp("/") || isOp("//") || isOp("%") do
        val op = peek.get.asInstanceOf[OpT].s
        pos += 1
        e = Bin(op, e, unary())
      e

    private def unary(): Expr =
      if isOp("-") then
        pos += 1
        Unary("-", unary())
      else
        postfix(atom())

    private def args(close: String): (List[Expr], List[(String, Expr)]) =
      val pos0 = List.newBuilder[Expr]
      val kws  = List.newBuilder[(String, Expr)]
      while !isOp(close) do
        (peek, toks.lift(pos + 1)) match
          case (Some(NameT(n)), Some(OpT("="))) =>
            pos += 2
            kws += n -> expr()
          case _ =>
            pos0 += expr()
        if isOp(",") then
          pos += 1
        else if !isOp(close) then
          unsupported(s"expected `,` or `${close}` in `${code}`")
      expectOp(close)
      (pos0.result(), kws.result())

    private def postfix(start: Expr): Expr =
      var e    = start
      var done = false
      while !done do
        peek match
          case Some(OpT(".")) =>
            pos += 1
            peek match
              case Some(NameT(n)) =>
                pos += 1
                e = Attr(e, n)
              case _ =>
                unsupported(s"`${code}`")
          case Some(OpT("[")) =>
            pos += 1
            val idx = expr()
            expectOp("]")
            e = Index(e, idx)
          case Some(OpT("(")) =>
            pos += 1
            val (a, kw) = args(")")
            e = Call(e, a, kw)
          case Some(OpT("|")) =>
            pos += 1
            val name =
              peek match
                case Some(NameT(n)) =>
                  pos += 1
                  n
                case _ =>
                  unsupported(s"filter in `${code}`")
            val fargs =
              if isOp("(") then
                pos += 1
                args(")")._1
              else
                Nil
            e = Filter(e, name, fargs)
          case _ =>
            done = true
      end while
      e

    end postfix

    private def atom(): Expr =
      peek match
        case Some(StrT(s)) =>
          pos += 1
          // Adjacent string literals concatenate
          var v = s
          while peek.exists(_.isInstanceOf[StrT]) do
            v += peek.get.asInstanceOf[StrT].s
            pos += 1
          Lit(v)
        case Some(NumT(v)) =>
          pos += 1
          Lit(v)
        case Some(NameT("true" | "True")) =>
          pos += 1
          Lit(true)
        case Some(NameT("false" | "False")) =>
          pos += 1
          Lit(false)
        case Some(NameT("none" | "None")) =>
          pos += 1
          Lit(null)
        case Some(NameT(n)) =>
          pos += 1
          Name(n)
        case Some(OpT("(")) =>
          pos += 1
          val first = expr()
          if isOp(",") then
            // A tuple: evaluate as a list
            val items = List.newBuilder[Expr]
            items += first
            while isOp(",") do
              pos += 1
              if !isOp(")") then
                items += expr()
            expectOp(")")
            ListE(items.result())
          else
            expectOp(")")
            first
        case Some(OpT("[")) =>
          pos += 1
          ListE(args("]")._1)
        case Some(OpT("{")) =>
          pos += 1
          val items = List.newBuilder[(Expr, Expr)]
          while !isOp("}") do
            val k = expr()
            expectOp(":")
            items += k -> expr()
            if isOp(",") then
              pos += 1
          expectOp("}")
          DictE(items.result())
        case _ =>
          unsupported(s"`${code}`")

  end ExprParser

  // ---------------------------------------------------------------------------------------------
  // Evaluation

  /** A rendering environment: nested scopes of variables */
  class Env(parent: Option[Env]):
    private val vars = mutable.Map.empty[String, Any]

    def lookup(name: String): Option[Any] = vars.get(name).orElse(parent.flatMap(_.lookup(name)))
    def set(name: String, v: Any): Unit   = vars(name) = v
    def child: Env                        = Env(Some(this))

  /** Called for each `{% if %}` whose condition calls `is_incremental()` */
  type IsIncrementalHook = Int => Unit

  /** Render parsed nodes in an environment */
  def render(nodes: List[Node], env: Env, onIsIncremental: IsIncrementalHook = _ => ()): String =
    val out = StringBuilder()
    renderTo(nodes, env, out, onIsIncremental)
    out.result()

  private def renderTo(
      nodes: List[Node],
      env: Env,
      out: StringBuilder,
      hook: IsIncrementalHook
  ): Unit = nodes.foreach {
    case Text(t) =>
      out ++= t
    case Output(e, line) =>
      out ++= str(eval(e, env, line))
    case If(branches, orElse, line) =>
      if branches.exists(b => callsIsIncremental(b._1)) then
        hook(line)
      branches.find(b => truthy(eval(b._1, env, line))) match
        case Some((_, body)) =>
          renderTo(body, env, out, hook)
        case None =>
          renderTo(orElse, env, out, hook)
    case For(targets, iter, body, orElse, line) =>
      val items = iterate(eval(iter, env, line), line)
      if items.isEmpty then
        renderTo(orElse, env, out, hook)
      else
        items
          .zipWithIndex
          .foreach { (item, i) =>
            val scope = env.child
            bindTargets(scope, targets, item, line)
            scope.set(
              "loop",
              ListMap[String, Any](
                "index"     -> (i + 1).toLong,
                "index0"    -> i.toLong,
                "first"     -> (i == 0),
                "last"      -> (i == items.size - 1),
                "length"    -> items.size.toLong,
                "revindex"  -> (items.size - i).toLong,
                "revindex0" -> (items.size - i - 1).toLong
              )
            )
            renderTo(body, scope, out, hook)
          }
    case SetVar(targets, e, line) =>
      bindTargets(env, targets, eval(e, env, line), line)
    case m: MacroDef =>
      env.set(m.name, macroFunction(m, env, hook))
  }

  /** A callable that renders the macro body with its arguments bound */
  def macroFunction(m: MacroDef, defEnv: Env, hook: IsIncrementalHook): DbtFunction = DbtFunction(
    m.name,
    (args, kwargs, line) =>
      if args.size > m.params.size then
        throw DbtUnsupportedException(s"too many arguments to macro `${m.name}`", line)
      val scope = defEnv.child
      m.params
        .zipWithIndex
        .foreach { case ((p, default), i) =>
          val v =
            if i < args.size then
              args(i)
            else
              kwargs
                .get(p)
                .orElse(default.map(d => eval(d, scope, m.line)))
                .getOrElse(
                  throw DbtUnsupportedException(
                    s"missing argument `${p}` of macro `${m.name}`",
                    line
                  )
                )
          scope.set(p, v)
        }
      kwargs
        .keys
        .find(k => !m.params.exists(_._1 == k))
        .foreach { k =>
          throw DbtUnsupportedException(s"unknown argument `${k}` of macro `${m.name}`", line)
        }
      render(m.body, scope, hook)
  )

  private def bindTargets(env: Env, targets: List[String], v: Any, line: Int): Unit =
    targets match
      case List(t) =>
        env.set(t, v)
      case _ =>
        val items = iterate(v, line)
        if items.size != targets.size then
          throw DbtUnsupportedException(s"cannot unpack into ${targets.mkString(", ")}", line)
        targets.zip(items).foreach((t, x) => env.set(t, x))

  private def iterate(v: Any, line: Int): List[Any] =
    v match
      case l: List[?] =>
        l
      case m: ListMap[?, ?] =>
        m.keys.toList
      case s: String =>
        s.map(_.toString).toList
      case null =>
        throw DbtUnsupportedException("iterating over none", line)
      case other =>
        throw DbtUnsupportedException(s"iterating over ${str(other)}", line)

  /** Python-style truthiness */
  def truthy(v: Any): Boolean =
    v match
      case null =>
        false
      case b: Boolean =>
        b
      case l: Long =>
        l != 0
      case d: Double =>
        d != 0
      case s: String =>
        s.nonEmpty
      case l: List[?] =>
        l.nonEmpty
      case m: Map[?, ?] =>
        m.nonEmpty
      case _ =>
        true

  /** Render a value as Jinja prints it */
  def str(v: Any): String =
    v match
      case null =>
        "None"
      case true =>
        "True"
      case false =>
        "False"
      case s: String =>
        s
      case l: List[?] =>
        l.map(repr).mkString("[", ", ", "]")
      case m: Map[?, ?] =>
        m.map((k, x) => s"${repr(k)}: ${repr(x)}").mkString("{", ", ", "}")
      case other =>
        other.toString

  private def repr(v: Any): String =
    v match
      case s: String =>
        "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"
      case other =>
        str(other)

  private def num(v: Any, line: Int): Either[Long, Double] =
    v match
      case l: Long =>
        Left(l)
      case i: Int =>
        Left(i.toLong)
      case d: Double =>
        Right(d)
      case b: Boolean =>
        Left(
          if b then
            1L
          else
            0L
        )
      case other =>
        throw DbtUnsupportedException(s"arithmetic on ${repr(other)}", line)

  private def arith(op: String, a: Any, b: Any, line: Int): Any =
    (num(a, line), num(b, line)) match
      case (Left(x), Left(y)) =>
        op match
          case "+" =>
            x + y
          case "-" =>
            x - y
          case "*" =>
            x * y
          case "/" =>
            x.toDouble / y.toDouble
          case "//" =>
            Math.floorDiv(x, y)
          case "%" =>
            Math.floorMod(x, y)
      case (x, y) =>
        val dx = x.fold(_.toDouble, identity)
        val dy = y.fold(_.toDouble, identity)
        op match
          case "+" =>
            dx + dy
          case "-" =>
            dx - dy
          case "*" =>
            dx * dy
          case "/" =>
            dx / dy
          case "//" =>
            Math.floor(dx / dy)
          case "%" =>
            dx - dy * Math.floor(dx / dy)

  private def equal(a: Any, b: Any): Boolean =
    (a, b) match
      case (x: Long, y: Double) =>
        x.toDouble == y
      case (x: Double, y: Long) =>
        x == y.toDouble
      case (x: DbtRelation, y: String) =>
        x.name == y
      case (x: String, y: DbtRelation) =>
        x == y.name
      case _ =>
        a == b

  private def compareValues(a: Any, b: Any, line: Int): Int =
    (a, b) match
      case (x: String, y: String) =>
        x.compareTo(y)
      case _ =>
        val x = num(a, line).fold(_.toDouble, identity)
        val y = num(b, line).fold(_.toDouble, identity)
        x.compareTo(y)

  /** Evaluate an expression */
  def eval(e: Expr, env: Env, line: Int): Any =
    e match
      case Lit(v) =>
        v
      case Name(n) =>
        env.lookup(n) match
          case Some(DbtUnavailable(what)) =>
            throw DbtUnsupportedException(what, line)
          case Some(v) =>
            v
          case None =>
            throw DbtUnsupportedException(s"`${n}`", line)
      case ListE(items) =>
        items.map(eval(_, env, line))
      case DictE(items) =>
        ListMap.from(items.map((k, v) => str(eval(k, env, line)) -> eval(v, env, line)))
      case Attr(obj, name) =>
        attribute(eval(obj, env, line), name, e, line)
      case Index(obj, idx) =>
        (eval(obj, env, line), eval(idx, env, line)) match
          case (l: List[?], i: Long) =>
            val j =
              if i < 0 then
                l.size + i.toInt
              else
                i.toInt
            l.lift(j).getOrElse(throw DbtUnsupportedException("list index out of range", line))
          case (m: Map[?, ?], k) =>
            m.asInstanceOf[Map[Any, Any]].getOrElse(k, null)
          case (s: String, i: Long) =>
            s.lift(i.toInt).map(_.toString).getOrElse("")
          case (o, _) =>
            throw DbtUnsupportedException(s"indexing ${repr(o)}", line)
      case Call(fn, args, kwargs) =>
        eval(fn, env, line) match
          case f: DbtFunction =>
            f.call(
              args.map(eval(_, env, line)),
              ListMap.from(kwargs.map((k, v) => k -> eval(v, env, line))),
              line
            )
          case other =>
            throw DbtUnsupportedException(s"calling `${describe(fn)}`", line)
      case Filter(Name(n), "default" | "d", args) if env.lookup(n).isEmpty =>
        args.headOption.map(eval(_, env, line)).orNull
      case Filter(x, name, args) =>
        filter(eval(x, env, line), name, args.map(eval(_, env, line)), line)
      case Unary("not", x) =>
        !truthy(eval(x, env, line))
      case Unary("-", x) =>
        arith("-", 0L, eval(x, env, line), line)
      case Unary(op, _) =>
        throw DbtUnsupportedException(s"`${op}`", line)
      case Bin("and", l, r) =>
        val lv = eval(l, env, line)
        if truthy(lv) then
          eval(r, env, line)
        else
          lv
      case Bin("or", l, r) =>
        val lv = eval(l, env, line)
        if truthy(lv) then
          lv
        else
          eval(r, env, line)
      case Bin(op, l, r) =>
        val lv = eval(l, env, line)
        val rv = eval(r, env, line)
        op match
          case "~" =>
            str(lv) + str(rv)
          case "+" if lv.isInstanceOf[String] && rv.isInstanceOf[String] =>
            lv.toString + rv.toString
          case "+" if lv.isInstanceOf[List[?]] && rv.isInstanceOf[List[?]] =>
            lv.asInstanceOf[List[Any]] ++ rv.asInstanceOf[List[Any]]
          case "+" | "-" | "*" | "/" | "//" | "%" =>
            arith(op, lv, rv, line)
          case "==" =>
            equal(lv, rv)
          case "!=" =>
            !equal(lv, rv)
          case "<" =>
            compareValues(lv, rv, line) < 0
          case ">" =>
            compareValues(lv, rv, line) > 0
          case "<=" =>
            compareValues(lv, rv, line) <= 0
          case ">=" =>
            compareValues(lv, rv, line) >= 0
          case "in" =>
            rv match
              case l: List[?] =>
                l.exists(equal(_, lv))
              case m: Map[?, ?] =>
                m.asInstanceOf[Map[Any, Any]].contains(lv)
              case s: String =>
                s.contains(str(lv))
              case other =>
                throw DbtUnsupportedException(s"`in` on ${repr(other)}", line)
          case _ =>
            throw DbtUnsupportedException(s"`${op}`", line)
        end match
      case Cond(t, c, f) =>
        if truthy(eval(c, env, line)) then
          eval(t, env, line)
        else
          eval(f, env, line)
      case IsTest(x, test, _, negated) =>
        val result =
          test match
            case "defined" =>
              x match
                case Name(n) =>
                  env.lookup(n).isDefined
                case _ =>
                  true
            case "none" =>
              eval(x, env, line) == null
            case "string" =>
              eval(x, env, line).isInstanceOf[String]
            case "number" =>
              eval(x, env, line) match
                case _: Long | _: Double =>
                  true
                case _ =>
                  false
            case "iterable" | "sequence" =>
              eval(x, env, line) match
                case _: List[?] | _: String | _: Map[?, ?] =>
                  true
                case _ =>
                  false
            case "mapping" =>
              eval(x, env, line).isInstanceOf[Map[?, ?]]
            case other =>
              throw DbtUnsupportedException(s"`is ${other}` test", line)
        if negated then
          !result
        else
          result

  private def describe(e: Expr): String =
    e match
      case Name(n) =>
        n
      case Attr(o, n) =>
        s"${describe(o)}.${n}"
      case Call(f, _, _) =>
        s"${describe(f)}()"
      case _ =>
        "expression"

  private def attribute(obj: Any, name: String, e: Expr, line: Int): Any =
    def method(f: (List[Any], ListMap[String, Any]) => Any): DbtFunction = DbtFunction(
      name,
      (args, kw, _) => f(args, kw)
    )
    obj match
      case m: Map[?, ?] =>
        val mm = m.asInstanceOf[Map[String, Any]]
        name match
          case "items" =>
            method((_, _) => mm.toList.map((k, v) => List(k, v)))
          case "keys" =>
            method((_, _) => mm.keys.toList)
          case "values" =>
            method((_, _) => mm.values.toList)
          case "get" =>
            method((args, _) => mm.getOrElse(str(args.head), args.lift(1).orNull))
          case _ if mm.contains(name) =>
            mm(name)
          case _ =>
            throw DbtUnsupportedException(s"`${describe(e)}`", line)
      case s: String =>
        name match
          case "upper" =>
            method((_, _) => s.toUpperCase)
          case "lower" =>
            method((_, _) => s.toLowerCase)
          case "strip" =>
            method((_, _) => s.trim)
          case "replace" =>
            method((args, _) => s.replace(str(args(0)), str(args(1))))
          case "split" =>
            method { (args, _) =>
              args.headOption match
                case Some(sep) =>
                  s.split(java.util.regex.Pattern.quote(str(sep)), -1).toList
                case None =>
                  s.trim.split("\\s+").toList
            }
          case "startswith" =>
            method((args, _) => s.startsWith(str(args.head)))
          case "endswith" =>
            method((args, _) => s.endsWith(str(args.head)))
          case _ =>
            throw DbtUnsupportedException(s"`${describe(e)}`", line)
      case _ =>
        throw DbtUnsupportedException(s"`${describe(e)}`", line)
    end match

  end attribute

  private def filter(v: Any, name: String, args: List[Any], line: Int): Any =
    name match
      case "lower" =>
        str(v).toLowerCase
      case "upper" =>
        str(v).toUpperCase
      case "trim" =>
        str(v).trim
      case "string" =>
        str(v)
      case "int" =>
        num(v, line).fold(identity, _.toLong)
      case "length" | "count" =>
        v match
          case l: List[?] =>
            l.size.toLong
          case m: Map[?, ?] =>
            m.size.toLong
          case other =>
            str(other).length.toLong
      case "join" =>
        iterate(v, line).map(str).mkString(args.headOption.map(str).getOrElse(""))
      case "default" | "d" =>
        if v == null then
          args.headOption.orNull
        else
          v
      case "list" =>
        iterate(v, line)
      case "replace" =>
        str(v).replace(str(args(0)), str(args(1)))
      case other =>
        throw DbtUnsupportedException(s"`| ${other}` filter", line)

end DbtJinja
