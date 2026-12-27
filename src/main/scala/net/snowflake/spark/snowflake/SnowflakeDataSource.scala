/*
 * Copyright 2015-2025 Snowflake Computing
 * Copyright 2015 TouchType Ltd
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

package net.snowflake.spark.snowflake

import java.util

import scala.collection.JavaConverters._

import net.snowflake.spark.snowflake.Utils.SNOWFLAKE_SOURCE_SHORT_NAME
import net.snowflake.spark.snowflake.v2.{SnowflakeBatchWrite, SnowflakeSourceRelation, SnowflakeTable, SnowflakeV2}
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession, SQLContext}
import org.apache.spark.sql.connector.catalog.{Table, TableProvider}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.sources._
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.slf4j.LoggerFactory

/**
 * The Snowflake source of `format("snowflake")`. Spark reads it as a DSv2 table (SnowflakeTable);
 * a save with a save mode, and what Spark still resolves as a DSv1 relation, come through the
 * DSv1 entry points here. All of them read with the DSv2 scan and write with the DSv2 batch
 * write.
 */
abstract class SnowflakeDataSource(jdbcWrapper: JDBCWrapper)
    extends TableProvider
    with RelationProvider
    with SchemaRelationProvider
    with CreatableRelationProvider
    with DataSourceRegister {

  override def shortName(): String = SNOWFLAKE_SOURCE_SHORT_NAME

  private val log = LoggerFactory.getLogger(getClass)

  override def inferSchema(options: CaseInsensitiveStringMap): StructType = {
    val params = SnowflakeV2.parameters(
      SparkSession.active, SnowflakeTable.options(options.asCaseSensitiveMap().asScala.toMap))
    SnowflakeV2.schema(params, jdbcWrapper)
  }

  // The schema of a read with .schema(...), of a write, or of a table created with USING
  // snowflake, so Spark doesn't ask Snowflake for it
  override def supportsExternalMetadata(): Boolean = true

  override def getTable(
      schema: StructType,
      partitioning: Array[Transform],
      properties: util.Map[String, String]): Table = {
    ensureConnectorOptionsRedacted(SparkSession.active)
    val options = SnowflakeTable.options(properties.asScala.toMap)
    SnowflakeTable.requireUrl(options)
    new SnowflakeTable(schema, options, jdbcWrapper)
  }

  /**
    * A relation using parameters from Spark SQL DDL.
    * Resolves the schema using JDBC connection over provided URL, which must contain credentials.
    */
  override def createRelation(sqlContext: SQLContext,
                              parameters: Map[String, String]): BaseRelation = {
    ensureConnectorOptionsRedacted(sqlContext.sparkSession)
    SnowflakeTable.requireUrl(parameters)
    val params = Parameters.mergeParameters(parameters)
    new SnowflakeSourceRelation(jdbcWrapper, params, None)(sqlContext)
  }

  /**
    * A relation using user-provided schema, so no inference over JDBC will be used.
    */
  override def createRelation(sqlContext: SQLContext,
                              parameters: Map[String, String],
                              schema: StructType): BaseRelation = {
    ensureConnectorOptionsRedacted(sqlContext.sparkSession)
    SnowflakeTable.requireUrl(parameters)
    val params = Parameters.mergeParameters(parameters)
    new SnowflakeSourceRelation(jdbcWrapper, params, Some(schema))(sqlContext)
  }

  /**
    * Creates a Relation instance by first writing the contents of the given DataFrame to Snowflake
    */
  override def createRelation(sqlContext: SQLContext,
                              saveMode: SaveMode,
                              parameters: Map[String, String],
                              data: DataFrame): BaseRelation = {

    val params = Parameters.mergeParameters(parameters)
    val table = params.table.getOrElse {
      throw new IllegalArgumentException(
        "For save operations you must specify a Snowfake table name with the 'dbtable' parameter"
      )
    }

    def tableExists: Boolean = jdbcWrapper.tableExists(params, table.toString)

    val (doSave, dropExisting) = saveMode match {
      case SaveMode.Append => (true, false)
      case SaveMode.Overwrite => (true, true)
      case SaveMode.ErrorIfExists =>
        if (tableExists) {
          sys.error(
            s"Table $table already exists! (SaveMode is set to ErrorIfExists)"
          )
        } else {
          (true, false)
        }
      case SaveMode.Ignore =>
        if (tableExists) {
          log.info(s"Table $table already exists -- ignoring save request.")
          (false, false)
        } else {
          (true, false)
        }
    }

    if (doSave) {
      val updatedParams = parameters.updated("overwrite", dropExisting.toString)
      SnowflakeBatchWrite.run(
        data, Parameters.mergeParameters(updatedParams), saveMode, jdbcWrapper)
    }

    createRelation(sqlContext, parameters)
  }
  // Hardening: Register connector-specific sensitive option names so that
  // Spark's plan redaction (SaveIntoDataSourceCommand.simpleString, event logs,
  // History Server UI) masks them. Without this, pem_private_key and similar keys
  // appear in plaintext in shared cluster logs.
  private val CONNECTOR_SENSITIVE_OPTION_KEYS: Seq[String] = Seq(
    "pem_private_key", "sfpassword", "sfprivatekeypassphrase",
    "awsaccesskey", "awssecretkey",
    "oauthclientid", "oauthclientsecret",
    "temporary_aws_access_key_id", "temporary_aws_secret_access_key",
    "temporary_aws_session_token", "temporary_azure_sas_token",
    "proxy_password"
  )

  private[snowflake] def ensureConnectorOptionsRedacted(spark: SparkSession): Unit = {
    // Extend spark.sql.redaction.options.regex to include our sensitive keys.
    // We only write the config once (guard on first-call by checking for our marker).
    val MARKER = "pem_private_key"
    val optKey = "spark.sql.redaction.options.regex"
    val existing = spark.conf.get(optKey, "(?i)url")
    if (!existing.contains(MARKER)) {
      val additionalPattern = CONNECTOR_SENSITIVE_OPTION_KEYS.mkString("(?i)(", "|", ")")
      spark.conf.set(optKey, s"$additionalPattern|$existing")
    }
  }
}
