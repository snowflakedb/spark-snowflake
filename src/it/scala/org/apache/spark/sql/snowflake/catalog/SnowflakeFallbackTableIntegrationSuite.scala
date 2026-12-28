package org.apache.spark.sql.snowflake.catalog

import java.util

import net.snowflake.spark.snowflake.{IntegrationSuiteBase, Utils}
import org.apache.spark.sql.connector.catalog.{
  Identifier,
  Table,
  TableCatalog,
  TableChange
}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import scala.collection.JavaConverters._

/** Loads every Snowflake table in the configured schema as a SnowflakeFallbackTable. */
class SnowflakeFallbackTestCatalog extends TableCatalog {
  private var catalogName: String = _
  private var options: Map[String, String] = Map.empty

  override def initialize(name: String, opts: CaseInsensitiveStringMap): Unit = {
    catalogName = name
    options = opts.asCaseSensitiveMap().asScala.toMap
  }

  override def name(): String = catalogName

  override def loadTable(ident: Identifier): Table =
    new SnowflakeFallbackTable(
      s"$catalogName.${ident.name()}", options, SnowflakeTableName(Seq(ident.name())),
      IcebergTimeTravel.Main)

  override def listTables(namespace: Array[String]): Array[Identifier] = Array.empty

  override def createTable(
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: util.Map[String, String]): Table =
    throw new UnsupportedOperationException("createTable")

  override def alterTable(ident: Identifier, changes: TableChange*): Table =
    throw new UnsupportedOperationException("alterTable")

  override def dropTable(ident: Identifier): Boolean =
    throw new UnsupportedOperationException("dropTable")

  override def renameTable(oldIdent: Identifier, newIdent: Identifier): Unit =
    throw new UnsupportedOperationException("renameTable")
}

class SnowflakeFallbackTableIntegrationSuite extends IntegrationSuiteBase {
  import testImplicits._

  private val catalog = "sfv2"
  private val table = s"SPARK_V2_IT_$randomSuffix"
  private def qualified = s"$catalog.$table"

  override def beforeAll(): Unit = {
    super.beforeAll()
    sparkSession.conf.set(
      s"spark.sql.catalog.$catalog", classOf[SnowflakeFallbackTestCatalog].getName)
    connectorOptionsNoTable.foreach { case (k, v) =>
      sparkSession.conf.set(s"spark.sql.catalog.$catalog.$k", v)
    }
  }

  override def beforeEach(): Unit = {
    super.beforeEach()
    jdbcUpdate(s"create or replace table $table (ID INTEGER, NAME STRING)")
    jdbcUpdate(s"insert into $table values (1, 'a'), (2, 'b'), (3, 'c')")
  }

  override def afterAll(): Unit = {
    try {
      jdbcUpdate(s"drop table if exists $table")
    } finally {
      super.afterAll()
    }
  }

  private def rows(sql: String): Seq[(Int, String)] =
    sparkSession.sql(sql).collect().toSeq
      .map(r => (r.getDecimal(0).intValue(), r.getString(1)))
      .sortBy(_._1)

  test("scan uses DSv2 with column, filter and limit pushdown") {
    val df = sparkSession.sql(s"SELECT ID, NAME FROM $qualified WHERE ID > 1 LIMIT 5")
    val plan = df.queryExecution.executedPlan.toString
    assert(plan.contains("SnowflakeScan"), plan)
    assert(plan.contains("WHERE"), plan)
    assert(plan.contains("LIMIT 5"), plan)
    assert(rows(s"SELECT ID, NAME FROM $qualified WHERE ID > 1") === Seq((2, "b"), (3, "c")))
  }

  test("Arrow and COPY UNLOAD reads return the same rows") {
    // GCS doesn't support COPY UNLOAD reads
    val modes =
      if ("gcp".equals(System.getenv("SNOWFLAKE_TEST_ACCOUNT"))) Seq("false")
      else Seq("false", "true")
    modes.foreach { unload =>
      val result = sparkSession.read
        .option("use_copy_unload", unload)
        .table(qualified)
        .collect()
        .map(r => (r.getDecimal(0).intValue(), r.getString(1)))
        .sortBy(_._1)
        .toSeq
      assert(result === Seq((1, "a"), (2, "b"), (3, "c")), s"use_copy_unload=$unload")
    }
  }

  test("INSERT INTO appends via stage upload and driver COPY") {
    sparkSession.sql(s"INSERT INTO $qualified VALUES (4, 'd'), (5, 'e')")
    assert(rows(s"SELECT ID, NAME FROM $qualified")
      === Seq((1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")))
  }

  test("Parquet append through DataFrameWriterV2") {
    Seq((BigDecimal(6), "f")).toDF("ID", "NAME")
      .writeTo(qualified)
      .option("use_parquet_in_write", "true")
      .append()
    assert(rows(s"SELECT ID, NAME FROM $qualified WHERE ID = 6") === Seq((6, "f")))
  }

  test("INSERT OVERWRITE truncates in place and keeps the table") {
    jdbcUpdate(s"alter table $table set comment = 'keep-me'")
    sparkSession.sql(s"INSERT OVERWRITE $qualified VALUES (9, 'z')")
    assert(rows(s"SELECT ID, NAME FROM $qualified") === Seq((9, "z")))
    val rs = Utils.runQuery(connectorOptionsNoTable, s"show tables like '$table'")
    assert(rs.next())
    assert(rs.getString("comment") === "keep-me")
  }
}
