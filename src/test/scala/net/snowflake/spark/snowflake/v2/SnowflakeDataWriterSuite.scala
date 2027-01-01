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

import java.io.{ByteArrayOutputStream, FileOutputStream}
import java.nio.file.Files
import java.sql.{Date, Timestamp}
import java.time.Instant

import net.snowflake.spark.snowflake.{Conversions, Parameters}
import net.snowflake.spark.snowflake.Parameters.MergedParameters
import net.snowflake.spark.snowflake.io.{ParquetUtils, StageFileWriter, SupportedFormat}
import net.snowflake.spark.snowflake.io.SupportedFormat.SupportedFormat
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.CatalystTypeConverters
import org.apache.spark.sql.snowflake.SnowflakeV2SparkUtils
import org.apache.spark.sql.types._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/** The upload lines of the DSv2 writer, as the connector has always written them. */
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

  private val ts = Timestamp.from(Instant.parse("2025-12-01T10:11:12.345Z"))
  private val epoch = Timestamp.from(Instant.EPOCH)

  private val rows = Seq(
    Row(1, "plain", BigDecimal("1.50").bigDecimal, ts,
      Date.valueOf("2025-12-01"), Array[Byte](1, 2, 3), Seq("a", "b"), true),
    Row(2, "pipe | \"quote\"\nnewline", null, null, null, null, null, null),
    Row(null, "  trim me  ", BigDecimal("-0.01").bigDecimal,
      epoch, Date.valueOf("1970-01-01"), Array[Byte](),
      Seq.empty[String], false))

  private def params(extra: (String, String)*): MergedParameters =
    MergedParameters(Parameters.DEFAULT_PARAMETERS ++
      Map("sfurl" -> "acct.snowflakecomputing.com:443", "sfuser" -> "u", "sfpassword" -> "p",
        "dbtable" -> "T") ++ extra)

  private def lines(format: SupportedFormat, p: MergedParameters, s: StructType): Seq[Any] = {
    val df = spark.createDataFrame(
      spark.sparkContext.parallelize(rows.map(r => Row.fromSeq(s.fieldNames.map(n =>
        r.get(schema.fieldIndex(n)))))), s)
    val toRow = CatalystTypeConverters.createToScalaConverter(s)
    val json = if (format == SupportedFormat.JSON) {
      Some(new SnowflakeV2SparkUtils.JsonRowWriter(
        SnowflakeWriteFormat.prepareSchemaForJson(s), "UTC"))
    } else {
      None
    }
    val convert = SnowflakeDataWriter.converter(format, s, p, json)
    df.queryExecution.toRdd.map(_.copy()).collect().toSeq
      .map(r => convert(toRow(r).asInstanceOf[Row]))
  }

  // An array is written as its Scala toString, which differs between Scala versions
  private val csvSchema = StructType(schema.filterNot(_.name == "TAGS"))

  // The CSV timestamp is in the JVM's time zone
  private def csvTimestamp(t: Timestamp): String = Conversions.formatTimestamp(t)

  test("CSV lines") {
    assert(lines(SupportedFormat.CSV, params(), csvSchema) == Seq(
      s"""1|"plain"|1.50|${csvTimestamp(ts)}|2025-12-01|AQID|true""",
      "2|\"pipe | \"\"quote\"\"\nnewline\"|||||",
      s"""|"  trim me  "|-0.01|${csvTimestamp(epoch)}|1970-01-01||false"""))
  }

  test("CSV lines with trim_space") {
    assert(lines(SupportedFormat.CSV, params("trim_space" -> "true"), csvSchema)(2) ==
      s"""|"trim me"|-0.01|${csvTimestamp(epoch)}|1970-01-01||false""")
  }

  test("JSON lines") {
    assert(lines(SupportedFormat.JSON, params(), schema) == Seq(
      """{"ID":1,"NAME":"plain","PRICE":1.50,"TS":"2025-12-01T10:11:12.345Z",""" +
        """"D":"2025-12-01","BIN":"AQID","TAGS":["a","b"],"FLAG":true}""",
      """{"ID":2,"NAME":"pipe | \"quote\"\nnewline","BIN":""}""",
      """{"NAME":"  trim me  ","PRICE":-0.01,"TS":"1970-01-01T00:00:00.000Z",""" +
        """"D":"1970-01-01","BIN":"","TAGS":[],"FLAG":false}"""))
  }

  test("column map keeps the mapped input columns in map order") {
    val p = params("columnmap" -> "Map(NAME -> C1, id -> C2)")
    assert(SnowflakeWriteFormat.columnMapIndices(schema, p).map(_.toSeq).contains(Seq(1, 0)))
    assert(SnowflakeWriteFormat.columnMapIndices(schema, params()).isEmpty)
    intercept[IllegalArgumentException](
      SnowflakeWriteFormat.columnMapIndices(schema, params("columnmap" -> "Map(NOPE -> C1)")))
  }

  test("lines stream to the stage file as they are written, and the stream stays open") {
    var closed = false
    val out = new ByteArrayOutputStream() {
      override def close(): Unit = closed = true
    }
    val writer = new StageFileWriter(SupportedFormat.CSV, csvSchema, None, params(), out)
    val written = Seq("1|\"a\"", "2|\"multi\nline\"", "3|\"unicode \u00e9\u4e2d\"")
    writer.write(written.head)
    assert(out.toString("UTF-8") == "1|\"a\"\n")
    written.tail.foreach(writer.write)
    writer.finishRows()
    assert(out.toString("UTF-8") == written.map(_ + "\n").mkString)
    assert(writer.rowCount == 3)
    assert(writer.dataSize == out.size())
    assert(!closed)
  }

  test("Parquet rows stream to the stage file, which finishing closes") {
    val parquetSchema = StructType(Seq(
      StructField("ID", IntegerType), StructField("NAME", StringType)))
    val dir = Files.createTempDirectory("stage-file-writer")
    try {
      val file = dir.resolve("0.parquet").toFile
      val writer = new StageFileWriter(SupportedFormat.PARQUET, parquetSchema,
        Some(ParquetUtils.convertStructToAvro(parquetSchema).toString()), params(),
        new FileOutputStream(file))
      val written = (1 to 2500).map(i => Row(i, if (i % 3 == 0) null else s"name $i"))
      written.foreach(writer.write)
      writer.finishRows()
      assert(writer.rowCount == 2500)
      assert(spark.read.parquet(file.getPath).collect().sortBy(_.getInt(0)).toSeq == written)
    } finally {
      Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete(_))
    }
  }
}
