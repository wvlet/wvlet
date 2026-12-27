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
      if name == "wvlet" then
        useBundledNative(script)
  }

  // The commands that NativeCommandRule may give to the native binary of the per-platform packages.
  // The binary itself says whether it can run a command line, before either CLI starts to work: it
  // exits with 0 and prints nothing. A missing library, or a warning about one, leaves it to the JVM
  private val nativeSnippet =
    """# Run build, run, and init on the bundled native binary when it can. WVLET_NATIVE=off never does,
      |# and WVLET_NATIVE=debug prints the choice. JVM settings need the JVM
      |WVLET_NATIVE_BIN="$PROG_HOME/runtime/bin/wvlet-native"
      |case "${1:-}" in
      |  build|run|init)
      |    if [ "${WVLET_NATIVE:-}" = off ] ; then
      |      WVLET_JVM_REASON="WVLET_NATIVE is off"
      |    elif [ -n "${JAVA_OPTS:-}${JVM_OPTS:-}" ] ; then
      |      WVLET_JVM_REASON="JAVA_OPTS or JVM_OPTS is set"
      |    elif [ ! -x "$WVLET_NATIVE_BIN" ] ; then
      |      WVLET_JVM_REASON="this package has no native binary"
      |    elif WVLET_JVM_REASON=$("$WVLET_NATIVE_BIN" native-check "$@" 2>&1 </dev/null) &&
      |        [ -z "$WVLET_JVM_REASON" ] ; then
      |      if [ "${WVLET_NATIVE:-}" = debug ] ; then echo "wvlet: running natively" >&2 ; fi
      |      exec "$WVLET_NATIVE_BIN" "$@"
      |    fi
      |    if [ "${WVLET_NATIVE:-}" = debug ] ; then
      |      echo "wvlet: running on the JVM: ${WVLET_JVM_REASON:-the native binary does not start}" >&2
      |    fi
      |    ;;
      |esac
      |
      |""".stripMargin

  /** Adds the choice before the launcher looks for Java */
  private def useBundledNative(launcher: File): Unit =
    val text   = IO.read(launcher)
    val marker = "\ncygwin=false\n"
    if !text.contains(nativeSnippet) then
      require(text.contains(marker), s"sbt-pack launcher layout changed: ${launcher}")
      IO.write(launcher, text.replace(marker, s"\n${nativeSnippet}${marker.drop(1)}"))

end Launchers
