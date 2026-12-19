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

import java.sql.{Date, Timestamp}

import net.snowflake.spark.snowflake.{DefaultSnowflakeWriter, Parameters}
import net.snowflake.spark.snowflake.Parameters.MergedParameters
import net.snowflake.spark.snowflake.io.SupportedFormat
import net.snowflake.spark.snowflake.io.SupportedFormat.SupportedFormat
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.CatalystTypeConverters
import org.apache.spark.sql.snowflake.SnowflakeV2SparkUtils
import org.apache.spark.sql.types._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/** The DSv2 writer must produce the same upload lines as the DSv1 writer. */
class SnowflakeDataWriterSuite extends AnyFunSuite with BeforeAndAfterAll {

  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    SparkSession.getActiveSession.foreach(_.stop())
    SparkSession.getDefaultSession.foreach(_.stop())
    spark = SparkSession.builder().master("local[1]")
      .config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
  }

  override def afterAll(): Unit = if (spark != null) spark.stop()

  private val schema = StructType(Seq(
    StructField("ID", IntegerType),
    StructField("NAME", StringType),
    StructField("PRICE", DecimalType(10, 2)),
    StructField("TS", TimestampType),
    StructField("D", DateType),
    StructField("BIN", BinaryType),
    StructField("TAGS", ArrayType(StringType)),
    StructField("FLAG", BooleanType)))

  private val rows = Seq(
    Row(1, "plain", BigDecimal("1.50").bigDecimal, Timestamp.valueOf("2025-12-01 10:11:12.345"),
      Date.valueOf("2025-12-01"), Array[Byte](1, 2, 3), Seq("a", "b"), true),
    Row(2, "pipe | \"quote\"\nnewline", null, null, null, null, null, null),
    Row(null, "  trim me  ", BigDecimal("-0.01").bigDecimal,
      Timestamp.valueOf("1970-01-01 00:00:00"), Date.valueOf("1970-01-01"), Array[Byte](),
      Seq.empty[String], false))

  private def params(extra: (String, String)*): MergedParameters =
    MergedParameters(Parameters.DEFAULT_PARAMETERS ++
      Map("sfurl" -> "acct.snowflakecomputing.com:443", "sfuser" -> "u", "sfpassword" -> "p",
        "dbtable" -> "T") ++ extra)

  private def compare(format: SupportedFormat, p: MergedParameters): Unit = {
    val df = spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
    val v1 = DefaultSnowflakeWriter.dataFrameToRDD(spark.sqlContext, df, p, format)._1
      .collect().toSeq

    val toRow = CatalystTypeConverters.createToScalaConverter(schema)
    val json = if (format == SupportedFormat.JSON) {
      Some(new SnowflakeV2SparkUtils.JsonRowWriter(
        DefaultSnowflakeWriter.prepareSchemaForJson(schema), "UTC"))
    } else {
      None
    }
    val convert = SnowflakeDataWriter.converter(format, schema, p, json)
    val v2 = df.queryExecution.toRdd.map(_.copy()).collect().toSeq
      .map(r => convert(toRow(r).asInstanceOf[Row]))

    assert(v2 == v1)
  }

  test("CSV lines match the DSv1 writer") {
    compare(SupportedFormat.CSV, params())
  }

  test("CSV lines match the DSv1 writer with trim_space") {
    compare(SupportedFormat.CSV, params("trim_space" -> "true"))
  }

  test("JSON lines match the DSv1 writer") {
    compare(SupportedFormat.JSON, params())
  }

  test("column map keeps the mapped input columns in map order") {
    val p = params("columnmap" -> "Map(NAME -> C1, id -> C2)")
    assert(DefaultSnowflakeWriter.columnMapIndices(schema, p).map(_.toSeq).contains(Seq(1, 0)))
    assert(DefaultSnowflakeWriter.columnMapIndices(schema, params()).isEmpty)
    intercept[IllegalArgumentException](
      DefaultSnowflakeWriter.columnMapIndices(schema, params("columnmap" -> "Map(NOPE -> C1)")))
  }

  test("spilled rows read back unchanged") {
    val strings = Seq("a|b", "multi\nline", "unicode \u00e9\u4e2d", "") ++
      (1 to 2500).map(_.toString)
    val stringSpill = new SpillFile(stringRows = true)
    try {
      strings.foreach(stringSpill.add)
      assert(stringSpill.readBack().toList == strings)
    } finally {
      stringSpill.delete()
    }

    val parquetRows = (1 to 2500).map(i => Row(i, s"name $i", null))
    val rowSpill = new SpillFile(stringRows = false)
    try {
      parquetRows.foreach(rowSpill.add)
      assert(rowSpill.readBack().toList == parquetRows)
    } finally {
      rowSpill.delete()
    }

    val empty = new SpillFile(stringRows = false)
    try assert(empty.readBack().isEmpty) finally empty.delete()
  }
}
