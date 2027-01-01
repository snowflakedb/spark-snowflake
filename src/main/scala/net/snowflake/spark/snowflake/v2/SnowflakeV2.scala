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

import net.snowflake.spark.snowflake.{DefaultJDBCWrapper, DefaultSource, JDBCWrapper, Parameters}
import net.snowflake.spark.snowflake.Parameters.MergedParameters
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.connector.write.WriteBuilder
import org.apache.spark.sql.types.StructType

/** DSv2 reads and writes of a Snowflake table, for DSv2 tables outside the connector's package. */
object SnowflakeV2 {

  /** Connector parameters, merged as DefaultSource merges them for a relation. */
  def parameters(spark: SparkSession, parameters: Map[String, String]): MergedParameters = {
    new DefaultSource().ensureConnectorOptionsRedacted(spark)
    Parameters.mergeParameters(parameters)
  }

  /** The schema of what `params` reads: its dbtable, or its query. */
  def schema(params: MergedParameters): StructType = schema(params, DefaultJDBCWrapper)

  private[snowflake] def schema(params: MergedParameters, jdbcWrapper: JDBCWrapper): StructType = {
    val tableNameOrSubquery =
      params.query.map(q => s"($q)").orElse(params.table.map(_.toString)).get
    val conn = jdbcWrapper.getConnector(params)
    try {
      jdbcWrapper.resolveTable(conn, tableNameOrSubquery, params)
    } finally {
      conn.close()
    }
  }

  /** A scan of what `params` reads, which has `schema`. */
  def scanBuilder(tableName: String, params: MergedParameters, schema: StructType): ScanBuilder =
    new SnowflakeScanBuilder(tableName, params, schema)

  /** A write of rows of `dataSchema` to the dbtable of `params`. */
  def writeBuilder(
      tableName: String, params: MergedParameters, dataSchema: StructType): WriteBuilder =
    new SnowflakeWriteBuilder(tableName, params, dataSchema, DefaultJDBCWrapper)
}
