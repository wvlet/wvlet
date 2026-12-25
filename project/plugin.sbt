// Uni releases are published to repo.wvlet.org first; Maven Central limits release frequency and size
resolvers += "wvlet" at "https://repo.wvlet.org/maven2/"

val UNI_VERSION = "2026.12.16"

addSbtPlugin("org.scalameta" % "sbt-scalafmt"  % "2.6.2")
addSbtPlugin("com.eed3si9n"  % "sbt-buildinfo" % "0.14.0")

// For IntelliJ IDEA
addSbtPlugin("org.jetbrains.scala" % "sbt-ide-settings" % "1.1.4")

// For restarting servers with uniRestart sbt command as you edit source files
// (replaces sbt-revolver; not yet available for sbt 2)
addSbtPlugin("org.wvlet.uni" % "sbt-uni" % UNI_VERSION)

// For Scala.js
val SCALAJS_VERSION = sys.env.getOrElse("SCALAJS_VERSION", "1.23.0")
addSbtPlugin("org.scala-js" % "sbt-scalajs" % SCALAJS_VERSION)

// For Scala Native
addSbtPlugin("org.scala-native" % "sbt-scala-native" % "0.5.14")

// Cross-platform (JVM/JS/Native) crossProject support
// (replaces org.portable-scala sbt-scalajs-crossproject & sbt-scala-native-crossproject
// which have no sbt 2 build)
addSbtPlugin("org.wvlet.uni" % "sbt-uni-crossproject" % UNI_VERSION)

// Headless Chromium JSEnv for wvlet-ui tests (replaces scalajs-env-jsdom-nodejs, which is
// only published for Scala 2.13 and conflicts with sbt 2's Scala 3 meta-build).
addSbtPlugin("org.wvlet.uni" % "sbt-uni-playwright" % UNI_VERSION)

addDependencyTreePlugin

// For signing artifacts published to repo.wvlet.org
addSbtPlugin("com.github.sbt" % "sbt-pgp" % "2.4.0")

// For setting explicit versions for each commit
addSbtPlugin("com.github.sbt" % "sbt-dynver" % "5.2.0")

// For packaging Scala project into a executable folder
addSbtPlugin("org.xerial.sbt" % "sbt-pack" % "1.0.1")

scalacOptions ++= Seq("-deprecation", "-feature")
