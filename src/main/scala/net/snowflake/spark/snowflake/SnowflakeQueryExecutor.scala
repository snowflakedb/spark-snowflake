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

package net.snowflake.spark.snowflake

import java.io.{PrintWriter, StringWriter}

import net.snowflake.client.api.resultset.{SnowflakeResultSet, SnowflakeResultSetSerializable}
import net.snowflake.client.internal.jdbc.SnowflakeLoggedFeatureNotSupportedException
import net.snowflake.spark.snowflake.DefaultJDBCWrapper.DataBaseOperations
import net.snowflake.spark.snowflake.Parameters.MergedParameters
import net.snowflake.spark.snowflake.io.SupportedFormat.SupportedFormat
import net.snowflake.spark.snowflake.io.{SnowflakeResultSetRDD, StageDownloadSource, StageReader, SupportedFormat}
import net.snowflake.spark.snowflake.test.{TestHook, TestHookFlag}
import org.apache.spark.SparkContext
import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.types.StructType
import org.slf4j.{Logger, LoggerFactory}

import scala.collection.JavaConverters

/** The Arrow result chunks of a query, each read by one task. */
private[snowflake] case class ArrowQueryResult(
  resultSets: Array[SnowflakeResultSetSerializable],
  queryID: String
)

/** The files a query was unloaded to with COPY INTO a stage location. */
private[snowflake] case class UnloadQueryResult(
  format: SupportedFormat,
  source: StageDownloadSource
)

/**
 * Runs a read query on the driver. Shared by the DSv1 relation and the DSv2 scan, which only
 * differ in how they turn the result into partitions.
 */
private[snowflake] object SnowflakeQueryExecutor {

  private val log: Logger = LoggerFactory.getLogger(getClass)

  def checkApplicationOpen(sc: SparkContext): Unit = {
    val appId = sc.applicationId
    if (SparkConnectorContext.closedApplicationIDs.contains(appId)) {
      // don't execute any snowflake queries if the Spark application was closed.
      // Spark trigger `onApplicationEnd` listener early than stop tasks.
      // Connector cancels all running sql queries in the `onApplicationEnd` listener.
      // spark will re-run canceled Snowflake SQL queries in retries.
      throw new IllegalStateException(s"Spark Application ($appId) was closed")
    }
  }

  // JSON unload relies on Jackson field-name lookups. Top-level column names
  // containing characters like ':', ';', ',' or whitespace can fail to match
  // the keys in Snowflake's JSON output, which surfaces as silent nulls for
  // those columns (notably VariantType). CSV is position-based and unaffected,
  // and CSVConverter materializes VariantType from the JSON-text cell, so fall
  // back to CSV when any top-level field name is not JSON-lookup-safe.
  def unloadFormat(resultSchema: StructType): SupportedFormat = {
    def isJsonLookupSafeName(name: String): Boolean =
      name != null &&
        !name.exists(c => c == ':' || c == ';' || c == ',' || c.isWhitespace)
    if (Utils.containVariant(resultSchema) &&
        resultSchema.fields.forall(f => isJsonLookupSafeName(f.name))) {
      SupportedFormat.JSON
    } else {
      SupportedFormat.CSV
    }
  }

  def executeUnload(sqlContext: SQLContext,
                    params: MergedParameters,
                    statement: SnowflakeSQLStatement,
                    resultSchema: StructType): UnloadQueryResult = {
    val format = unloadFormat(resultSchema)
    UnloadQueryResult(format, StageReader.unloadToStage(sqlContext, params, statement, format))
  }

  def executeArrow(sc: SparkContext,
                   params: MergedParameters,
                   statement: SnowflakeSQLStatement): ArrowQueryResult = {
    val conn = DefaultJDBCWrapper.getConnector(params)
    try {
      Utils.genPrologueSql(params).foreach(x => x.execute(bindVariableEnabled = false)(conn))
      Utils.executePreActions(DefaultJDBCWrapper, conn, params, params.table)
      Utils.setLastSelect(statement.toString)
      log.info(s"Now executing below command to read from snowflake:\n${statement.toString}")

      val startTime = System.currentTimeMillis()
      val (resultSet, queryID, serializables) = try {
        if (params.isExecuteQueryWithSyncMode) {
          val rs = statement.execute(bindVariableEnabled = false)(conn)
          val queryID = rs.asInstanceOf[SnowflakeResultSet].getQueryID
          log.info(s"The query ID for reading from snowflake is: $queryID; " +
            s"The query ID URL is:\n${params.getQueryIDUrl(queryID)}")
          val objects = rs
            .asInstanceOf[SnowflakeResultSet]
            .getResultSetSerializables(params.expectedPartitionSize)
          (rs, queryID, objects)
        } else {
          val asyncRs = statement.executeAsync(bindVariableEnabled = false)(conn)
          val queryID = asyncRs.asInstanceOf[SnowflakeResultSet].getQueryID
          log.info(s"The query ID for async reading from snowflake is: $queryID; " +
            s"The query ID URL is:\n${params.getQueryIDUrl(queryID)}")
          SparkConnectorContext.addRunningQuery(sc, conn, queryID)
          // The query is executed in async mode, getResultSetSerializables() is blocked
          // until query is done.
          val objects = asyncRs
            .asInstanceOf[SnowflakeResultSet]
            .getResultSetSerializables(params.expectedPartitionSize)
          SparkConnectorContext.removeRunningQuery(sc, conn, queryID)
          (asyncRs, queryID, objects)
        }
      } catch {
        case ex: SnowflakeLoggedFeatureNotSupportedException =>
          // Spark connector requires JDBC version to be >= 3.13.9 from 2.9.2,
          // otherwise, SnowflakeLoggedFeatureNotSupportedException is raised.
          // For details refer to JIRA: SNOW-411516.
          val errorMessage = "Spark connector requires JDBC version to be greater than or equal" +
            s" to 3.13.9 from 2.9.2, the JDBC version in your environment is ${Utils.jdbcVersion}"
          // send telemetry message
          SnowflakeTelemetry.sendQueryStatus(
            conn,
            TelemetryConstValues.OPERATION_READ,
            statement.getLastQueryID(),
            TelemetryConstValues.STATUS_FAIL,
            System.currentTimeMillis() - startTime,
            Some(ex),
            errorMessage)
          // Re-throw the exception with more readable message
          throw new Exception(errorMessage, ex)
        case th: Throwable =>
          // send telemetry message
          SnowflakeTelemetry.sendQueryStatus(
            conn,
            TelemetryConstValues.OPERATION_READ,
            statement.getLastQueryID(),
            TelemetryConstValues.STATUS_FAIL,
            System.currentTimeMillis() - startTime,
            Some(th),
            "Hit exception when reading with arrow format")
          // Re-throw the exception
          throw th
      }
      Utils.setLastSelectQueryId(queryID)

      // JavaConversions is deprecated from Scala 2.12, JavaConverters is the
      // new API. But we need to support multiple Scala versions like 2.10, 2.11 and 2.12.
      // So JavaConversions.asScalaBuffer is used so far.
      val resultSetSerializables = JavaConverters.asScalaBuffer(serializables).toArray

      // The result set can be closed on master side, since is it not necessary.
      try {
        resultSet.close()
        // Inject negative test
        TestHook.raiseExceptionIfTestFlagEnabled(
          TestHookFlag.TH_ARROW_DRIVER_FAIL_CLOSE_RESULT_SET,
          "Negative test to raise error when driver closes a result set"
        )
      } catch {
        case th: Throwable => {
          val stringWriter = new StringWriter
          th.printStackTrace(new PrintWriter(stringWriter))
          log.warn(
            s"""${SnowflakeResultSetRDD.MASTER_LOG_PREFIX}:
               | Fail to close the original ResultSet, but it
               | is not necessary anymore, so regard it as warning.
               | ${th.getClass().getCanonicalName}; ${th.getMessage}
               | ${stringWriter.toString}
               |""".stripMargin.filter(_ >= ' ')
          )
        }
      }

      Utils.executePostActions(DefaultJDBCWrapper, conn, params, params.table)

      val endTime = System.currentTimeMillis()
      val (rowCount, dataSize) = printStatForSnowflakeResultSetRDD(
        resultSetSerializables, endTime - startTime, queryID)

      StageReader.sendEgressUsage(conn, queryID, rowCount, dataSize)
      SnowflakeTelemetry.send(conn.getTelemetry)

      ArrowQueryResult(resultSetSerializables, queryID)
    } finally {
      conn.close()
    }
  }

  // Print result set statistic information
  private def printStatForSnowflakeResultSetRDD(
    resultSetSerializables: Array[SnowflakeResultSetSerializable],
    queryTimeInMs: Long,
    queryID: String
  ): (Long, Long) = {
    var totalRowCount: Long = 0
    var totalCompressedSize: Long = 0
    var totalUnCompressedSize: Long = 0

    resultSetSerializables.foreach { resultSetSerializable =>
      {
        totalRowCount += resultSetSerializable.getRowCount
        totalCompressedSize += resultSetSerializable.getCompressedDataSizeInBytes
        totalUnCompressedSize += resultSetSerializable.getUncompressedDataSizeInBytes
      }
    }

    val partitionCount = resultSetSerializables.length
    log.info(s"""${SnowflakeResultSetRDD.MASTER_LOG_PREFIX}: Total statistics:
         | partitionCount=$partitionCount rowCount=$totalRowCount
         | compressSize=${Utils.getSizeString(totalCompressedSize)}
         | unCompressSize=${Utils.getSizeString(totalUnCompressedSize)}
         | QueryTime=${Utils.getTimeString(queryTimeInMs)} QueryID=$queryID
         |""".stripMargin.filter(_ >= ' '))

    val aveCount = totalRowCount / partitionCount
    val aveCompressSize = totalCompressedSize / partitionCount
    val aveUnCompressSize = totalUnCompressedSize / partitionCount
    log.info(
      s"""${SnowflakeResultSetRDD.MASTER_LOG_PREFIX}:
         | Average statistics per partition: rowCount=$aveCount
         | compressSize=${Utils.getSizeString(aveCompressSize)}
         | unCompressSize=${Utils.getSizeString(aveUnCompressSize)}
         |""".stripMargin.filter(_ >= ' ')
    )
    (totalRowCount, totalCompressedSize)
  }
}
