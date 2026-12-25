import sbt.*

/** Changes to the launcher scripts that sbt-pack writes */
object Launchers:
  // Lets the sbt-pack launchers run the Java runtime that the per-platform CLI packages bundle in
  // runtime/ (.github/scripts/add-jlink-runtime.sh). It goes right before the launcher checks
  // JAVACMD, after sbt-pack's macOS branch has set JAVACMD to the first java on PATH, so it wins
  // over JAVA_HOME and PATH without changing the PATH that child processes see.
  // The bundled runtime's class path lists jars in byte order: its AOT cache needs the training order.
  // See design/releasing.md
  private val bundledRuntimeLauncherSnippet =
    """# Prefer the Java runtime bundled in the per-platform packages (runtime/)
      |WVLET_CLASSPATH=""
      |BUNDLED_JAVA_VERSION=""
      |if [ -x "$PROG_HOME/runtime/bin/java" ] ; then
      |  JAVA_HOME="$PROG_HOME/runtime"
      |  JAVACMD="$JAVA_HOME/bin/java"
      |  export JAVA_HOME
      |  BUNDLED_JAVA_VERSION=$(sed -n 's/^JAVA_VERSION="\([0-9]*\).*/\1/p' "$JAVA_HOME/release")
      |  WVLET_CLASSPATH=$(printf '%s\n' "$PROG_HOME"/lib/*.jar | LC_ALL=C sort | paste -sd: -)
      |  # The JVM runs without the cache when it doesn't match, e.g. under -Xmx over 32g; quietly
      |  if [ -f "$PROG_HOME/runtime/wvlet.aot" ] ; then
      |    JAVA_OPTS="-XX:AOTCache='$PROG_HOME/runtime/wvlet.aot' -Xlog:aot=off -Xlog:cds=off $JAVA_OPTS"
      |  fi
      |fi
      |
      |""".stripMargin

  // The launcher's class path, or the bundled runtime's ordered one
  private val launcherClasspath    = "-cp \"'${PROG_HOME}/lib/*${CLASSPATH_SUFFIX}'\""
  private val launcherClasspathFix =
    "-cp \"'${WVLET_CLASSPATH:-${PROG_HOME}/lib/*${CLASSPATH_SUFFIX}}'\""

  // Starting the bundled java only to ask for its version costs about 30 ms
  private val launcherJavaVersion    = "JAVA_VERSION=$(getJavaVersion \"$JAVACMD\")"
  private val launcherJavaVersionFix =
    "JAVA_VERSION=${BUNDLED_JAVA_VERSION:-$(getJavaVersion \"$JAVACMD\")}"

  def useBundledRuntime(packDir: File, launchers: Iterable[String]): Unit = launchers.foreach {
    name =>
      val script = packDir / "bin" / name
      val text   = IO.read(script)
      val marker = "\nif [ ! -x \"$JAVACMD\" ] ; then\n"
      if !text.contains(bundledRuntimeLauncherSnippet) then
        require(
          Seq(marker, launcherClasspath, launcherJavaVersion).forall(text.contains(_)),
          s"sbt-pack launcher layout changed: ${script}"
        )
        IO.write(
          script,
          text
            .replace(marker, s"\n${bundledRuntimeLauncherSnippet}${marker.drop(1)}")
            .replace(launcherClasspath, launcherClasspathFix)
            .replace(launcherJavaVersion, launcherJavaVersionFix)
        )
  }

end Launchers
