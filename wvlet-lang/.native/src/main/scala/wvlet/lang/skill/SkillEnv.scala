package wvlet.lang.skill

/** Environment variables, for code that also runs on Node.js */
private[lang] object SkillEnv:
  /** The variable, also when it is set to an empty text */
  def lookup(name: String): Option[String] = sys.env.get(name)

  /** The variable, unless it is empty */
  def get(name: String): Option[String] = lookup(name).filter(_.nonEmpty)
