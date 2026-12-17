/*
 * Copyright 2015-2019 Snowflake Computing
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import java.io.File

import scala.util.Properties
import scala.xml.{Elem, Node => XmlNode, NodeSeq => XmlNodeSeq}
import scala.xml.transform.{RewriteRule, RuleTransformer}

val sparkVersion = settingKey[String]("Spark version")

/*
 * Don't change the variable name "sparkConnectorVersion" because
 * jenkins job "BumpUpSparkConnectorVersion" depends on it.
 * If it has to be changed, please also change the script:
 * Tests/jenkins/BumpUpSparkConnectorVersion/run.sh
 * in snowflake repository.
 */
val sparkConnectorVersion = "3.2.4"

// Extract major.minor from a version string like "3.5.0" -> "3.5"
def sparkMajorMinor(version: String): String = {
  val parts = version.split('.')
  if (parts.length >= 2) s"${parts(0)}.${parts(1)}" else version
}

// Extract major version from a version string like "3.5.0" -> 3
def sparkMajor(version: String): Int = {
  scala.util.Try(version.takeWhile(_ != '.').toInt).getOrElse(3)
}

def versionedSourceDirs(base: File, sparkVer: String): Seq[File] = {
  val mm = sparkMajorMinor(sparkVer)
  val common = Seq(base / "scala")
  if (sparkMajor(sparkVer) >= 4) {
    common ++ Seq(base / "4.x" / "scala", base / mm / "scala")
  } else {
    common :+ (base / mm / "scala")
  }
}

// SnowflakeFallbackCatalog extends Iceberg's SparkCatalog, and Iceberg publishes no Spark 4.2
// runtime before 1.13.0, so Spark 4.2 builds leave out the catalog package and Iceberg.
def hasIcebergCatalog(sparkVer: String): Boolean = sparkVer < "4.2.0"

def withoutUnsupportedCatalog(sources: Seq[File], sparkVer: String): Seq[File] =
  if (hasIcebergCatalog(sparkVer)) sources
  else sources.filterNot(_.getPath.contains("/org/apache/spark/sql/snowflake/catalog/"))

def specialJvmOptions(sparkVer: String): Seq[String] = {
  if (sparkVer >= "4.0.0") {
    Seq(
      "base/java.lang", "base/java.lang.invoke", "base/java.lang.reflect",
      "base/java.io", "base/java.net", "base/java.nio",
      "base/java.util", "base/java.util.concurrent", "base/java.util.concurrent.atomic",
      "base/sun.nio.ch", "base/sun.nio.cs", "base/sun.security.action",
      "base/sun.util.calendar", "security.jgss/sun.security.krb5"
    ).map("--add-opens=java." + _ + "=ALL-UNNAMED")
  } else {
    Seq()
  }
}

lazy val ItTest = config("it") extend Test

// Test to use self-download or self-build JDBC driver
// unmanagedJars in Compile += file(s"lib/snowflake-jdbc-3.12.12.jar")

lazy val root = project.withId("spark-snowflake").in(file("."))
  .configs(ItTest)
  .settings(inConfig(ItTest)(Defaults.testSettings))
  .settings(Defaults.coreDefaultSettings)
  .settings(Defaults.itSettings)
  .settings(
    name := "spark-snowflake",
    organization := "net.snowflake",

    sparkVersion := System.getProperty("sparkVersion", "4.1.0"),

    version := s"${sparkConnectorVersion}-spark_${sparkMajorMinor(sparkVersion.value)}",

    Compile / sourceGenerators += Def.task {
      val file = (Compile / sourceManaged).value /
        "net" / "snowflake" / "spark" / "snowflake" / "BuildInfo.scala"
      IO.write(file,
        s"""package net.snowflake.spark.snowflake
           |
           |private[snowflake] object BuildInfo {
           |  val connectorVersion = "$sparkConnectorVersion"
           |}
           |""".stripMargin)
      Seq(file)
    }.taskValue,

    // Note: String comparison works for our version set (3.5, 4.0, 4.1, 4.2) but
    // would break for e.g. "3.5.10" vs "3.5.9". Keep versions to X.Y.Z format.
    scalaVersion := {
      sys.props.getOrElse("scalaVersion",
        if (sparkVersion.value >= "4.2.0") "2.13.18"
        else if (sparkVersion.value >= "4.1.0") "2.13.17"
        else if (sparkVersion.value >= "4.0.0") "2.13.16"
        else "2.12.18"
      )
    },

    crossScalaVersions := {
      if (sparkVersion.value >= "4.0.0") {
        Seq() // Spark 4.x is Scala 2.13 only; no cross compilation
      } else {
        Seq("2.12.18", "2.13.14")
      }
    },

    // sbt-scoverage 2.3.0 resolves scalac-scoverage-plugin_<SCALA>:2.3.0, which is
    // not published for Scala 2.13.17+ (404 on Maven Central — only 2.5.2+ exists).
    // Override per-Scala so the compiler plugin matches an actually-published version.
    coverageScalacPluginVersion := (scalaVersion.value match {
      case "2.13.17" | "2.13.18" => "2.5.2"
      case _                     => "2.3.0"
    }),

    javacOptions ++= {
      if (sparkVersion.value >= "4.0.0") {
        Seq("-source", "17", "-target", "17")
      } else {
        Seq("-source", "1.8", "-target", "1.8")
      }
    },

    // Version-specific source directories:
    //   common (src/main/scala) is always included
    //   Spark 3.5 builds add src/main/3.5/
    //   Spark 4.x builds add src/main/4.x/ + src/main/4.0/, src/main/4.1/ or src/main/4.2/
    Compile / unmanagedSourceDirectories :=
      versionedSourceDirs((Compile / sourceDirectory).value, sparkVersion.value),

    Test / unmanagedSourceDirectories :=
      versionedSourceDirs((Test / sourceDirectory).value, sparkVersion.value) :+
        (Test / sourceDirectory).value / "java",

    ItTest / unmanagedSourceDirectories :=
      versionedSourceDirs((ItTest / sourceDirectory).value, sparkVersion.value),

    Compile / unmanagedSources :=
      withoutUnsupportedCatalog((Compile / unmanagedSources).value, sparkVersion.value),

    Test / unmanagedSources :=
      withoutUnsupportedCatalog((Test / unmanagedSources).value, sparkVersion.value),

    licenses += "Apache-2.0" -> url("http://opensource.org/licenses/Apache-2.0"),
    credentials += Credentials(Path.userHome / ".ivy2" / ".credentials"),
    // Set up GPG key for release build from environment variable: GPG_HEX_CODE
    // Build jenkins job must have set it, otherwise, the release build will fail.
    credentials += Credentials(
      "GnuPG Key ID",
      "gpg",
      Properties.envOrNone("GPG_HEX_CODE").getOrElse("Jenkins_build_not_set_GPG_HEX_CODE"),
      "ignored" // this field is ignored; passwords are supplied by pinentry
    ),
    libraryDependencies ++= {
      val sv = sparkVersion.value
      // parquet-avro:1.13.1 needs to be pinned for Apache Spark 3.5 because
      // v1.15.2 is incompatible.
      val parquetAvroVersion = if (sv >= "4.0.0") "1.15.2" else "1.13.1"
      Seq(
        "net.snowflake" % "snowflake-jdbc" % "4.0.2",
        "com.amazonaws" % "aws-java-sdk-s3" % "1.12.780",
        "com.microsoft.azure" % "azure-storage" % "8.6.6",
        "org.scalatest" %% "scalatest" % "3.2.19" % Test,
        "org.mockito" % "mockito-core" % "4.11.0" % Test,
        "org.apache.commons" % "commons-lang3" % "3.18.0" % "provided",
        // For test to read/write from postgresql
        "org.postgresql" % "postgresql" % "42.5.4" % Test,
        "org.apache.spark" %% "spark-core" % sv % "provided, test",
        "org.apache.spark" %% "spark-sql" % sv % "provided, test",
        "org.apache.spark" %% "spark-catalyst" % sv % "provided, test",
        "org.apache.spark" %% "spark-mllib" % sv % "test",
        "org.apache.spark" %% "spark-core" % sv % "provided, test" classifier "tests",
        "org.apache.spark" %% "spark-sql" % sv % "provided, test" classifier "tests",
        "org.apache.spark" %% "spark-catalyst" % sv %
          "provided, test" classifier "tests",
        "org.apache.spark" %% "spark-core" % sv % "provided, test"
          classifier "test-sources",
        "org.apache.spark" %% "spark-sql" % sv % "provided, test"
          classifier "test-sources",
        "org.apache.spark" %% "spark-catalyst" % sv % "provided, test"
          classifier "test-sources",
        "org.apache.parquet" % "parquet-avro" % parquetAvroVersion
      ) ++ (
        // SnowflakeFallbackCatalog extends Iceberg's SparkCatalog
        // Iceberg 1.7+ needs Java 11+ (1.11 needs 17); Spark 3.5 still builds/tests on Java 8
        if (hasIcebergCatalog(sv)) Seq(
          "org.apache.iceberg" %% s"iceberg-spark-runtime-${sparkMajorMinor(sv)}" %
            (if (sv >= "4.0.0") "1.11.0" else "1.6.1") % "provided, test"
        ) else Seq.empty
      ) ++ (
        if (sv >= "4.0.0") Seq(
          "org.apache.spark" %% "spark-sql-api" % sv % "provided, test"
        ) else Seq.empty
      )
    },

    dependencyOverrides ++= Seq(
      "com.fasterxml.jackson.core"   % "jackson-core"          % "2.15.2",
      "com.fasterxml.jackson.core"   % "jackson-databind"      % "2.15.2",
      "com.fasterxml.jackson.core"   % "jackson-annotations"   % "2.15.2",
      "com.fasterxml.jackson.module" %% "jackson-module-scala" % "2.15.2"
    ),

    assembly / assemblyShadeRules := Seq(
      ShadeRule.rename("com.amazonaws.**"       -> "net.snowflake.spark.shaded.amazonaws.@1").inAll,
      ShadeRule.rename("com.microsoft.azure.**" -> "net.snowflake.spark.shaded.azure.@1").inAll,
      ShadeRule.rename("software.amazon.ion.**" -> "net.snowflake.spark.shaded.amazonion.@1").inAll
    ),

    // Only fold the AWS and Azure SDKs (and their AWS-specific transitives) into
    // the assembly. Common libraries (jackson, joda-time, httpclient, commons-*,
    // slf4j) stay unbundled and resolve from the user's Spark/Hadoop classpath.
    assembly / assemblyExcludedJars := {
      val cp = (assembly / fullClasspath).value
      val keepPrefixes = Seq(
        "aws-java-sdk-", "jmespath-java-", "ion-java-",
        "azure-storage-", "azure-keyvault-core-"
      )
      cp.filter { entry =>
        val n = entry.data.getName
        !keepPrefixes.exists(p => n.startsWith(p))
      }
    },

    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "MANIFEST.MF")     => MergeStrategy.discard
      case PathList("META-INF", xs @ _*) if xs.lastOption.exists(s =>
            s.endsWith(".SF") || s.endsWith(".DSA") || s.endsWith(".RSA")) =>
        MergeStrategy.discard
      case PathList("module-info.class")           => MergeStrategy.discard
      case PathList(ps @ _*) if ps.lastOption.contains("module-info.class") =>
        MergeStrategy.discard
      case other =>
        val old = (assembly / assemblyMergeStrategy).value
        old(other)
    },

    Compile / packageBin := assembly.value,

    pomPostProcess := { (node: XmlNode) =>
      val rule = new RewriteRule {
        override def transform(n: XmlNode): XmlNodeSeq = n match {
          case e: Elem if e.label == "dependency" =>
            val groupId = (e \ "groupId").text
            if (groupId == "com.amazonaws" || groupId == "com.microsoft.azure") {
              XmlNodeSeq.Empty
            } else e
          case other => other
        }
      }
      new RuleTransformer(rule).transform(node).head
    },

    Compile / scalastyleSources ++= (Compile / unmanagedSourceDirectories).value,
    Test / scalastyleSources ++= (Test / unmanagedSourceDirectories).value,

    Test / testOptions += Tests.Argument("-oF"),
    Test / fork := true,
    Test / javaOptions ++= Seq("-Xms1024M", "-Xmx4096M"),
    Test / javaOptions ++= specialJvmOptions(sparkVersion.value),
    Test / javaOptions += s"-DexpectedConnectorVersion=$sparkConnectorVersion",

    // Release settings
    Global / pgpPassphrase := Properties.envOrNone("GPG_KEY_PASSPHRASE").map(_.toCharArray),

    publishMavenStyle := true,
    releaseCrossBuild := true,
    licenses += ("Apache-2.0", url("http://www.apache.org/licenses/LICENSE-2.0")),
    releasePublishArtifactsAction := PgpKeys.publishSigned.value,

    pomExtra :=
      <url>https://github.com/snowflakedb/spark-snowflake</url>
        <scm>
          <url>git@github.com:snowflakedb/spark-snowflake.git</url>
          <connection>scm:git:git@github.com:snowflakedb/spark-snowflake.git</connection>
        </scm>
        <developers>
          <developer>
            <id>MarcinZukowski</id>
            <name>Marcin Zukowski</name>
            <url>https://github.com/MarcinZukowski</url>
          </developer>
          <developer>
            <id>etduwx</id>
            <name>Edward Ma</name>
            <url>https://github.com/etduwx</url>
          </developer>
          <developer>
            <id>binglihub</id>
            <name>Bing Li</name>
            <url>https://github.com/binglihub</url>
          </developer>
        </developers>,

    // New setting for the Central Portal
    publishTo := {
      val centralSnapshots = "https://central.sonatype.com/repository/maven-snapshots/"
      if (isSnapshot.value) {
        Some("central-snapshots" at centralSnapshots)
      } else {
        localStaging.value
      }
    }

  )
