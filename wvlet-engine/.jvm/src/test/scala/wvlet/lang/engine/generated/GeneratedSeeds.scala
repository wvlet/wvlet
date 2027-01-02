package wvlet.lang.engine.generated

/** The seeds that the tests of generated queries run, which the environment chooses */
object GeneratedSeeds:
  /** `WVLET_DIFF_FULL=1`: every fixed seed. PRs run the first ones only */
  val isFull: Boolean = sys.env.get("WVLET_DIFF_FULL").contains("1")

  /** `WVLET_DIFF_SEED=<n>`: one seed */
  val replay: Option[Long] = sys.env.get("WVLET_DIFF_SEED").map(_.toLong)

  /** `WVLET_DIFF_CASES=<n>`: new seeds */
  val cases: Option[Int] = sys.env.get("WVLET_DIFF_CASES").map(_.toInt)

  /** The seed to replay, new ones, or else the fixed seeds */
  def orElse(fixed: => Seq[Long]): Seq[Long] =
    (replay, cases) match
      case (Some(s), _) =>
        Seq(s)
      case (None, Some(n)) =>
        val base = System.nanoTime()
        (0 until n).map(base + _)
      case _ =>
        fixed

end GeneratedSeeds
