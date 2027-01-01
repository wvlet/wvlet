package wvlet.lang.skill

import scala.scalajs.js

/**
  * Environment variables, for code that also runs on Node.js. `sys.env` is empty on Scala.js, so
  * read Node's `process.env`
  */
private[lang] object SkillEnv:
  /** The variable, also when it is set to an empty text */
  def lookup(name: String): Option[String] =
    // A browser has no `process`
    if js.typeOf(js.Dynamic.global.process) == "undefined" then
      None
    else
      val v = js.Dynamic.global.process.env.selectDynamic(name)
      if js.isUndefined(v) || v == null then
        None
      else
        Some(v.toString)

  /** The variable, unless it is empty */
  def get(name: String): Option[String] = lookup(name).filter(_.nonEmpty)
