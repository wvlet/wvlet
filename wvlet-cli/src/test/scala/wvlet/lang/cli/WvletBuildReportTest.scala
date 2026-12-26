package wvlet.lang.cli

/** The JVM `wvlet build`, whose models run on the flow executor, prints the same report */
class WvletBuildReportTest extends BuildReportTest:

  override protected def execute(args: Array[String]): Unit = WvletMain.main(args)

end WvletBuildReportTest
