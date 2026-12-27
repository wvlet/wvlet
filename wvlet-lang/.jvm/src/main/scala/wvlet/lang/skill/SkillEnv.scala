package wvlet.lang.skill

/** Environment variables for the skill installer */
private[lang] object SkillEnv:
  def get(name: String): Option[String] = sys.env.get(name).filter(_.nonEmpty)
