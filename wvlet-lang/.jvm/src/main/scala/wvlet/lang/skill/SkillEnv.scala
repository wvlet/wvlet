package wvlet.lang.skill

/** Environment variables for the skill installer */
private[lang] object SkillEnv:
  /** The variable, also when it is set to an empty text */
  def lookup(name: String): Option[String] = sys.env.get(name)

  def get(name: String): Option[String] = lookup(name).filter(_.nonEmpty)
