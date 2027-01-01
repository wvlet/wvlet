package wvlet.lang.compiler.codegen

/** Builds SQL text of several lines around other SQL */
private[compiler] object SqlTemplate:
  extension (sc: StringContext)
    /**
      * The `s` interpolator with a margin of `|` in the template. Unlike `s"""...""".stripMargin`,
      * it keeps the lines of the arguments, which may start with a `|` of their own: a
      * concatenation, or the text of a string
      */
    def sql(args: Any*): String =
      val parts = sc
        .parts
        .zipWithIndex
        .map { (part, i) =>
          if i == 0 then
            part.stripMargin
          else
            // The first line goes on after an argument
            val (rest, lines) = part.span(_ != '\n')
            rest + lines.stripMargin
        }
      StringContext(parts*).s(args*)
