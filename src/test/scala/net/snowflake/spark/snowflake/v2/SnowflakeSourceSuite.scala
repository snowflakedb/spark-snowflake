/*
 * Copyright 2015-2025 Snowflake Computing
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

package net.snowflake.spark.snowflake.v2

import java.nio.file.Files

import scala.collection.JavaConverters._

import net.snowflake.spark.snowflake.{DefaultSource, JDBCWrapper, Parameters, ServerConnection}
import net.snowflake.spark.snowflake.Parameters.MergedParameters
import org.apache.spark.SPARK_VERSION
import org.apache.spark.sql.{SaveMode, SparkSession}
import org.apache.spark.sql.connector.catalog.TableCapability
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, DataSourceV2ScanRelation}
import org.apache.spark.sql.sources.{EqualTo, Filter, StringContains}
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/** How Spark reads and writes `format("snowflake")`, checked without a Snowflake account. */
class SnowflakeSourceSuite extends AnyFunSuite with BeforeAndAfterAll {

  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    SparkSession.getActiveSession.foreach(_.stop())
    SparkSession.getDefaultSession.foreach(_.stop())
    spark = SparkSession.builder().master("local[1]")
      .config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.warehouse.dir", Files.createTempDirectory("warehouse").toString)
      .getOrCreate()
  }

  override def afterAll(): Unit = if (spark != null) spark.stop()

  private val spark3 = SPARK_VERSION.startsWith("3.")

  private val options = Map("sfurl" -> "localhost:1", "sfuser" -> "u", "sfpassword" -> "p",
    "dbtable" -> "T")

  private val sqlOptions = options.map { case (k, v) => s"$k '$v'" }.mkString("OPTIONS (", ", ", ")")

  private val schema = StructType(Seq(StructField("ID", IntegerType), StructField("NAME", StringType)))

  /** A JDBC wrapper where the table exists and any connection fails the test. */
  private object ExistingTable extends JDBCWrapper {
    override def tableExists(params: MergedParameters, table: String): Boolean = true
    override def getConnector(params: MergedParameters): ServerConnection =
      fail("no connection expected")
  }

  private def messages(e: Throwable): String =
    Iterator.iterate(e)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")

  test("format(snowflake) reads are a DSv2 scan with columns and filters pushed") {
    val df = spark.read.format("snowflake").options(options).schema(schema).load()
      .filter("ID > 1").select("NAME")
    val scans = df.queryExecution.optimizedPlan.collect { case r: DataSourceV2ScanRelation => r }
    assert(scans.size == 1)
    val statement = scans.head.scan.asInstanceOf[SnowflakeScan].statement.statementString
    assert(statement == "SELECT \"NAME\" FROM identifier(?)(Some(T)) " +
      "WHERE ( ID IS NOT NULL) AND ID > ?(Some(1))", statement)
  }

  test("the table reports V1_BATCH_WRITE, so Spark sends a save to DefaultSource") {
    val table = new DefaultSource().getTable(schema, Array.empty, options.asJava)
    assert(table.capabilities().asScala == Set(TableCapability.BATCH_READ,
      TableCapability.V1_BATCH_WRITE, TableCapability.TRUNCATE))
  }

  test("a read with a user schema registers the connector's redacted options") {
    val key = "spark.sql.redaction.options.regex"
    spark.conf.unset(key)
    spark.read.format("snowflake").options(options).schema(schema).load()
    assert(spark.conf.get(key).contains("pem_private_key"), spark.conf.get(key))
  }

  test("a save to an existing table: Ignore doesn't write, ErrorIfExists fails") {
    val source = new DefaultSource(ExistingTable)
    val df = spark.createDataFrame(spark.sparkContext.emptyRDD[org.apache.spark.sql.Row], schema)
    assert(source.createRelation(spark.sqlContext, SaveMode.Ignore, options, df)
      .isInstanceOf[SnowflakeSourceRelation])
    val e = intercept[RuntimeException](
      source.createRelation(spark.sqlContext, SaveMode.ErrorIfExists, options, df))
    assert(e.getMessage.contains("already exists"))
  }

  test("table properties: OPTIONS of a session catalog table have an option. prefix") {
    assert(SnowflakeTable.options(Map("option.sfURL" -> "u", "dbtable" -> "T", "provider" -> "x"))
      == Map("sfURL" -> "u", "dbtable" -> "T", "provider" -> "x"))
  }

  test("a table without connection options explains what to do") {
    val noUrl = options - "sfurl"
    val fromTable = intercept[IllegalArgumentException](
      new DefaultSource().getTable(schema, Array.empty, noUrl.asJava))
    assert(fromTable.getMessage.contains("saveAsTable"))
    val fromRelation = intercept[IllegalArgumentException](
      new DefaultSource().createRelation(spark.sqlContext, noUrl))
    assert(fromRelation.getMessage.contains("saveAsTable"))

    // A connection Snowpark provides has no URL
    val provided = Map("connection_id" -> "c1", "dbtable" -> "T")
    new DefaultSource().getTable(schema, Array.empty, provided.asJava)
    new DefaultSource().createRelation(spark.sqlContext, provided, schema)
  }

  test("the DSv1 entry point pushes the filters the DSv2 scan pushes") {
    val relation = new DefaultSource().createRelation(spark.sqlContext, options, schema)
    val unpushed: Filter = StringContains("NOPE", "x")
    assert(relation.unhandledFilters(Array(EqualTo("ID", 1), unpushed)).toSeq == Seq(unpushed))
  }

  test("a table created with USING snowflake") {
    spark.sql(s"CREATE TABLE created (ID INT, NAME STRING) USING snowflake $sqlOptions")
    try {
      val relation = spark.table("created").queryExecution.analyzed.collectFirst {
        case r: DataSourceV2Relation => r.table.toString
        case r: LogicalRelation => r.relation.toString
      }
      def explain(sql: String): String = spark.sql(s"EXPLAIN $sql").collect().mkString
      val insert = explain("INSERT INTO created SELECT 1, 'a'")
      val overwrite = explain("INSERT OVERWRITE created SELECT 1, 'a'")
      if (spark3) {
        // Spark 3.5's session catalog loads every table as a DSv1 table
        assert(relation.contains("SnowflakeSourceRelation(T)"))
        assert(insert.contains("InsertIntoDataSourceCommand") && insert.contains(", false"))
        assert(overwrite.contains("InsertIntoDataSourceCommand") && overwrite.contains(", true"))
      } else {
        assert(relation.contains("SnowflakeTable(T)"))
        assert(insert.contains("AppendDataExecV1"), insert)
        assert(overwrite.contains("OverwriteByExpressionExecV1"), overwrite)
      }
    } finally {
      spark.sql("DROP TABLE created")
    }
  }

  test("V1Write writes an INSERT OVERWRITE as an overwrite") {
    val params = Parameters.mergeParameters(options)
    val builder = new SnowflakeV1WriteBuilder(params, ExistingTable)
    assert(builder.build().description().endsWith("(append)"))
    assert(builder.truncate().build().description().endsWith("(truncate and load)"))
  }

  test("saveAsTable fails before creating the table; useV1SourceList keeps the DSv1 path") {
    def saveAsTable(): Unit =
      spark.range(1).write.format("snowflake").options(options).saveAsTable("saved")
    val e = intercept[Exception](saveAsTable())
    // Spark 3.5.0 through 3.5.2 reject the append to the session catalog's DSv1 table before the
    // connector sees it; Spark 3.5.3 and later, and Spark 4, reach the connector's check
    assert(messages(e).contains("saveAsTable") ||
      messages(e).contains("does not support append in batch mode"), messages(e))
    assert(!spark.catalog.tableExists("saved"))

    spark.conf.set("spark.sql.sources.useV1SourceList", "snowflake")
    try {
      // The DSv1 save reaches the connection, which fails without a Snowflake account
      val v1 = intercept[Exception](saveAsTable())
      assert(!messages(v1).contains("saveAsTable"), messages(v1))
    } finally {
      spark.conf.unset("spark.sql.sources.useV1SourceList")
      spark.sql("DROP TABLE IF EXISTS saved")
    }
  }
}
