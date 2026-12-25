package wvlet.lang.dbt

import wvlet.lang.api.StatusCode

import scala.collection.immutable.ListMap

/**
  * A reader for the YAML subset that dbt project files use: block mappings and sequences, flow
  * sequences and mappings (`[a, b]`, `{k: v}`), quoted and plain scalars, block scalars (`|`, `>`),
  * and comments. Values are `ListMap[String, Any]`, `List[Any]`, `String`, `Long`, `Double`,
  * `Boolean`, or `null`. Anchors, tags, and multi-document files are rejected with an error.
  */
object DbtYaml:

  /** Parse a YAML document. An empty document is an empty mapping */
  def parse(text: String, fileName: String = "<yaml>"): Any =
    val lines = preprocess(text, fileName)
    if lines.isEmpty then
      ListMap.empty
    else
      val p = BlockParser(lines, fileName)
      val v = p.parseBlock(lines.head.indent)
      if p.pos < lines.length then
        p.fail(lines(p.pos), "unexpected content")
      v

  private case class Line(lineNo: Int, indent: Int, text: String)

  private def preprocess(text: String, fileName: String): IndexedSeq[Line] =
    val raw   = text.replace("\r\n", "\n").split("\n", -1).toIndexedSeq
    val lines = raw
      .zipWithIndex
      .map { (l, i) =>
        Line(i + 1, l.takeWhile(_ == ' ').length, l)
      }
    val docStarts = lines.filter(_.text.trim == "---")
    if docStarts.exists(_.lineNo > lines.find(l => isContent(l.text)).map(_.lineNo).getOrElse(0))
    then
      throw StatusCode
        .SYNTAX_ERROR
        .newException(s"${fileName}: multi-document YAML files are not supported")
    lines.filterNot(_.text.trim == "---")

  private def isContent(s: String): Boolean =
    val t = s.trim
    t.nonEmpty && !t.startsWith("#")

  /** Remove a trailing `# comment` outside quotes */
  private[dbt] def stripComment(s: String): String =
    var i       = 0
    var quote   = 0.toChar
    var result  = s
    var stopped = false
    while i < s.length && !stopped do
      val c = s.charAt(i)
      if quote != 0 then
        if c == quote then
          quote = 0
      else if c == '\'' || c == '"' then
        quote = c
      else if c == '#' && (i == 0 || s.charAt(i - 1) == ' ' || s.charAt(i - 1) == '\t') then
        result = s.substring(0, i)
        stopped = true
      i += 1
    result.replaceAll("\\s+$", "")

  private class BlockParser(all: IndexedSeq[Line], fileName: String):
    var pos = 0

    def fail(line: Line, msg: String): Nothing =
      throw StatusCode
        .SYNTAX_ERROR
        .newException(s"${fileName}:${line.lineNo}: ${msg}: ${line.text.trim}")

    private def skipBlank(): Unit =
      while pos < all.length && !isContent(all(pos).text) do
        pos += 1

    private def current: Option[Line] =
      skipBlank()
      if pos < all.length then
        Some(all(pos))
      else
        None

    private def content(l: Line): String = stripComment(l.text).trim

    def parseBlock(indent: Int): Any =
      current match
        case Some(l) if content(l).startsWith("- ") || content(l) == "-" =>
          parseSequence(l.indent)
        case Some(l) =>
          parseMapping(l.indent)
        case None =>
          null

    private def parseSequence(indent: Int): List[Any] =
      val items = List.newBuilder[Any]
      var done  = false
      while !done do
        current match
          case Some(l)
              if l.indent == indent && (content(l).startsWith("- ") || content(l) == "-") =>
            val rest = content(l).stripPrefix("-").dropWhile(_ == ' ')
            if rest.isEmpty then
              pos += 1
              current match
                case Some(next) if next.indent > indent =>
                  items += parseBlock(next.indent)
                case _ =>
                  items += null
            else
              // `- key: value` starts a mapping whose entries are indented to the key's column
              val keyIndent = l.indent + l.text.stripLeading.indexOf(rest)
              if looksLikeMappingEntry(rest) then
                items += parseMapping(keyIndent, firstLine = Some(rest), firstLineNo = l)
              else
                pos += 1
                items += parseValue(rest, l, indent)
          case _ =>
            done = true
      items.result()

    private def looksLikeMappingEntry(s: String): Boolean =
      !s.startsWith("[") && !s.startsWith("{") && !s.startsWith("'") && !s.startsWith("\"") &&
        splitKey(s).isDefined

    /** Split `key: value` at the first `: ` (or a trailing `:`) outside quotes */
    private def splitKey(s: String): Option[(String, String)] =
      val (key, keyEnd) =
        if s.startsWith("'") || s.startsWith("\"") then
          val q   = s.charAt(0)
          val end = s.indexOf(q, 1)
          if end < 0 then
            return None
          (s.substring(1, end), end + 1)
        else
          val idx =
            val a = s.indexOf(": ")
            if a >= 0 then
              a
            else if s.endsWith(":") then
              s.length - 1
            else
              -1
          if idx < 0 then
            return None
          (s.substring(0, idx).trim, idx)
      val rest = s.substring(keyEnd)
      if rest == ":" then
        Some((key, ""))
      else if rest.startsWith(": ") then
        Some((key, rest.substring(2).trim))
      else
        None

    private def parseMapping(
        indent: Int,
        firstLine: Option[String] = None,
        firstLineNo: Line = null
    ): ListMap[String, Any] =
      var entries = ListMap.empty[String, Any]
      var pending = firstLine.map(s => (s, firstLineNo))
      var done    = false
      while !done do
        val next: Option[(String, Line)] =
          pending match
            case Some(p) =>
              pending = None
              Some(p)
            case None =>
              current match
                case Some(l) if l.indent == indent && !content(l).startsWith("- ") =>
                  Some((content(l), l))
                case _ =>
                  None
        next match
          case None =>
            done = true
          case Some((text, line)) =>
            if text.startsWith("&") || text.startsWith("*") || text.startsWith("<<") ||
              text.startsWith("!")
            then
              fail(line, "YAML anchors, aliases, and tags are not supported")
            splitKey(text) match
              case None =>
                fail(line, "expected `key: value`")
              case Some((key, value)) =>
                pos += 1
                val v =
                  if value.isEmpty then
                    current match
                      case Some(n) if n.indent > indent =>
                        parseBlock(n.indent)
                      case Some(n)
                          if n.indent == indent &&
                            (content(n).startsWith("- ") || content(n) == "-") =>
                        parseSequence(indent)
                      case _ =>
                        null
                  else
                    parseValue(value, line, indent)
                entries = entries.updated(key, v)
      end while
      entries

    end parseMapping

    /** Parse an inline value; `pos` is already past `line` */
    private def parseValue(value: String, line: Line, indent: Int): Any =
      if value.startsWith("&") || value.startsWith("*") || value.startsWith("!") then
        fail(line, "YAML anchors, aliases, and tags are not supported")
      else if value.startsWith("|") || value.startsWith(">") then
        blockScalar(value, indent)
      else if value.startsWith("[") || value.startsWith("{") then
        // A flow collection may continue on the following lines
        var text = value
        while !balanced(text) && pos < all.length do
          text = text + " " + content(all(pos))
          pos += 1
        FlowParser(text, line, this).parseAll()
      else
        // A scalar continues on more-indented lines, folded with spaces
        val quote  = value.headOption.filter(c => c == '\'' || c == '"')
        var text   = value
        def closed = quote.forall(q => text.length > 1 && text.endsWith(q.toString))
        while pos < all.length && isContent(all(pos).text) && all(pos).indent > indent &&
          (quote.isEmpty || !closed)
        do
          val next =
            if quote.isDefined then
              all(pos).text.trim
            else
              content(all(pos))
          text = s"${text} ${next}"
          pos += 1
        scalar(text, line)

    private def balanced(s: String): Boolean =
      var depth = 0
      var quote = 0.toChar
      s.foreach { c =>
        if quote != 0 then
          if c == quote then
            quote = 0
        else if c == '\'' || c == '"' then
          quote = c
        else if c == '[' || c == '{' then
          depth += 1
        else if c == ']' || c == '}' then
          depth -= 1
      }
      depth <= 0

    private def blockScalar(header: String, parentIndent: Int): String =
      val folded = header.startsWith(">")
      val keep   = header.contains("+")
      val strip  = header.contains("-")
      val body   = List.newBuilder[String]
      var indent = -1
      var done   = false
      while !done && pos < all.length do
        val l = all(pos)
        if l.text.trim.isEmpty then
          body += ""
          pos += 1
        else if l.indent > parentIndent && (indent < 0 || l.indent >= indent) then
          if indent < 0 then
            indent = l.indent
          body += l.text.substring(indent)
          pos += 1
        else
          done = true
      val lines   = body.result()
      val trimmed =
        if keep then
          lines
        else
          lines.reverse.dropWhile(_.isEmpty).reverse
      val text =
        if folded then
          trimmed.mkString(" ")
        else
          trimmed.mkString("\n")
      if strip || trimmed.isEmpty then
        text
      else
        text + "\n"

    end blockScalar

    def scalar(s: String, line: Line): Any =
      if s.startsWith("'") then
        if !s.endsWith("'") || s.length < 2 then
          fail(line, "unterminated string")
        s.substring(1, s.length - 1).replace("''", "'")
      else if s.startsWith("\"") then
        if !s.endsWith("\"") || s.length < 2 then
          fail(line, "unterminated string")
        unescape(s.substring(1, s.length - 1))
      else
        plain(s)

  end BlockParser

  private def unescape(s: String): String =
    val b = StringBuilder()
    var i = 0
    while i < s.length do
      val c = s.charAt(i)
      if c == '\\' && i + 1 < s.length then
        s.charAt(i + 1) match
          case 'n' =>
            b += '\n'
          case 't' =>
            b += '\t'
          case '"' =>
            b += '"'
          case '\\' =>
            b += '\\'
          case other =>
            b += '\\'
            b += other
        i += 2
      else
        b += c
        i += 1
    b.result()

  private[dbt] def plain(s: String): Any =
    s match
      case "" | "~" | "null" | "Null" | "NULL" =>
        null
      case "true" | "True" | "TRUE" =>
        true
      case "false" | "False" | "FALSE" =>
        false
      case _ if s.matches("[-+]?[0-9]+") =>
        s.toLongOption.getOrElse(s)
      case _ if s.matches("[-+]?([0-9]+\\.[0-9]*|\\.[0-9]+)([eE][-+]?[0-9]+)?") =>
        s.toDouble
      case _ =>
        s

  /** Parser of flow collections: `[a, 'b', {k: v}]` */
  private class FlowParser(s: String, line: Line, block: BlockParser):
    private var i = 0

    def parseAll(): Any =
      val v = value()
      skipWs()
      if i < s.length then
        block.fail(line, "unexpected text after a flow collection")
      v

    private def skipWs(): Unit =
      while i < s.length && s.charAt(i).isWhitespace do
        i += 1

    private def value(): Any =
      skipWs()
      if i >= s.length then
        block.fail(line, "unexpected end of a flow collection")
      s.charAt(i) match
        case '[' =>
          i += 1
          val items = List.newBuilder[Any]
          skipWs()
          if i < s.length && s.charAt(i) == ']' then
            i += 1
          else
            var done = false
            while !done do
              items += value()
              skipWs()
              if i < s.length && s.charAt(i) == ',' then
                i += 1
                skipWs()
                if i < s.length && s.charAt(i) == ']' then
                  i += 1
                  done = true
              else if i < s.length && s.charAt(i) == ']' then
                i += 1
                done = true
              else
                block.fail(line, "expected `,` or `]`")
          items.result()
        case '{' =>
          i += 1
          var entries = ListMap.empty[String, Any]
          skipWs()
          if i < s.length && s.charAt(i) == '}' then
            i += 1
          else
            var done = false
            while !done do
              val k = value().toString
              skipWs()
              if i < s.length && s.charAt(i) == ':' then
                i += 1
              else
                block.fail(line, "expected `:` in a flow mapping")
              entries = entries.updated(k, value())
              skipWs()
              if i < s.length && s.charAt(i) == ',' then
                i += 1
                skipWs()
                if i < s.length && s.charAt(i) == '}' then
                  i += 1
                  done = true
              else if i < s.length && s.charAt(i) == '}' then
                i += 1
                done = true
              else
                block.fail(line, "expected `,` or `}`")
          entries
        case q @ ('\'' | '"') =>
          val start = i
          i += 1
          var done = false
          while !done do
            if i >= s.length then
              block.fail(line, "unterminated string")
            if s.charAt(i) == q then
              // '' escapes a single quote
              if q == '\'' && i + 1 < s.length && s.charAt(i + 1) == '\'' then
                i += 2
              else
                i += 1
                done = true
            else if q == '"' && s.charAt(i) == '\\' then
              i += 2
            else
              i += 1
          block.scalar(s.substring(start, i), line)
        case _ =>
          val start = i
          while i < s.length && !",]}".contains(s.charAt(i)) &&
            !(s.charAt(i) == ':' && (i + 1 >= s.length || s.charAt(i + 1) == ' '))
          do
            i += 1
          plain(s.substring(start, i).trim)
      end match

    end value

  end FlowParser

end DbtYaml
