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

package net.snowflake.spark.snowflake.io

import java.io.OutputStream
import java.nio.charset.StandardCharsets

import net.snowflake.spark.snowflake.Parameters.MergedParameters
import net.snowflake.spark.snowflake.io.SupportedFormat.SupportedFormat
import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.hadoop.conf.Configuration
import org.apache.parquet.avro.AvroParquetWriter
import org.apache.parquet.hadoop.ParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.spark.sql.Row
import org.apache.spark.sql.types.StructType

/**
 * Writes rows to a stage file's stream in the upload format: a line per CSV or JSON row, or
 * Parquet rows. Never closes the stream, except that finishing Parquet rows writes the footer
 * and closes it.
 *
 * @param avroSchema the Avro schema of `schema`, for Parquet
 */
private[snowflake] class StageFileWriter(
    format: SupportedFormat,
    schema: StructType,
    avroSchema: Option[String],
    param: MergedParameters,
    stream: OutputStream) {

  private val parquetSchema: Schema =
    if (format == SupportedFormat.PARQUET) new Schema.Parser().parse(avroSchema.get) else null

  private val parquetWriter: ParquetWriter[GenericData.Record] =
    if (format == SupportedFormat.PARQUET) {
      val config = new Configuration()
      config.setBoolean("parquet.avro.write-old-list-structure", false)
      AvroParquetWriter.builder[GenericData.Record](new ParquetUtils.StreamOutputFile(stream))
        .withSchema(parquetSchema)
        .withConf(config)
        .withCompressionCodec(CompressionCodecName.SNAPPY)
        .build()
    } else {
      null
    }

  private var rows: Long = 0
  private var bytes: Long = 0

  def rowCount: Long = rows

  /** The uncompressed size of the CSV or JSON lines; 0 for Parquet. */
  def dataSize: Long = bytes

  /** Writes a CSV or JSON line (a String), or a Parquet row (a Row). */
  def write(row: Any): Unit = {
    if (parquetWriter != null) {
      parquetWriter.write(
        ParquetUtils.rowToAvroRecord(row.asInstanceOf[Row], parquetSchema, schema, param))
    } else {
      val line = row.asInstanceOf[String].getBytes(StandardCharsets.UTF_8)
      stream.write(line)
      stream.write('\n')
      bytes += line.length + 1
    }
    rows += 1
  }

  /** Ends the rows; for Parquet this writes the footer and closes the stream. */
  def finishRows(): Unit = if (parquetWriter != null) parquetWriter.close()
}
