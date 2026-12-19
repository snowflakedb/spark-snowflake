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
package org.apache.spark.sql.snowflake

import java.io.{CharArrayWriter, File}

import org.apache.spark.SparkEnv
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.json.{JSONOptions, JacksonGenerator}
import org.apache.spark.sql.types.StructType

/** Spark internals used by the DSv2 write path, which runs in executor tasks. */
object SnowflakeV2SparkUtils {

  /** A new file in one of Spark's local scratch directories. */
  def createLocalTempFile(prefix: String): File = {
    val dir = Option(SparkEnv.get)
      .map(env => new File(org.apache.spark.util.Utils.getLocalDir(env.conf)))
      .getOrElse(new File(System.getProperty("java.io.tmpdir")))
    File.createTempFile(prefix, ".tmp", dir)
  }

  /** Converts rows to JSON lines the way Dataset.toJSON does. */
  class JsonRowWriter(schema: StructType, timeZoneId: String) {
    private val writer = new CharArrayWriter()
    private val gen = new JacksonGenerator(
      schema, writer, new JSONOptions(Map.empty[String, String], timeZoneId, ""))

    def toJson(row: InternalRow): String = {
      gen.write(row)
      gen.flush()
      val json = writer.toString
      writer.reset()
      json
    }

    def close(): Unit = gen.close()
  }
}
