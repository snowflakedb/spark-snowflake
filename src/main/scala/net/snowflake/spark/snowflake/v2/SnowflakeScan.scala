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

import java.io.InputStream

import net.snowflake.client.api.resultset.SnowflakeResultSetSerializable
import net.snowflake.spark.snowflake._
import net.snowflake.spark.snowflake.Parameters.MergedParameters
import net.snowflake.spark.snowflake.io.{ResultIterator, SnowflakeRDD, SupportedFormat}
import net.snowflake.spark.snowflake.io.SupportedFormat.SupportedFormat
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.StructType
import org.slf4j.LoggerFactory

/**
 * A DSv2 scan of what `params` reads: its dbtable, or its query as a subquery, as for the DSv1
 * relation. Columns, filters and a limit are pushed into the SELECT sent to Snowflake.
 *
 * @param tableName  the table name shown in plans
 * @param fullSchema the schema of what `params` reads
 */
private[snowflake] class SnowflakeScanBuilder(
    tableName: String,
    params: MergedParameters,
    fullSchema: StructType)
  extends ScanBuilder
    with SupportsPushDownRequiredColumns
    with SupportsPushDownFilters
    with SupportsPushDownLimit {

  private var requiredSchema: Option[StructType] = None
  private var pushed: Array[Filter] = Array.empty
  private var limit: Option[Int] = None

  override def pruneColumns(requiredSchema: StructType): Unit =
    this.requiredSchema = Some(requiredSchema)

  override def pushFilters(filters: Array[Filter]): Array[Filter] = {
    // DSv2 names a nested or non-identifier column as s.a or `my col`, which the
    // pushdown would emit as an identifier; only plain top-level names are pushed.
    val columns = fullSchema.fieldNames.toSet
    val (supported, unsupported) = filters.partition(filter =>
      filter.references.forall(columns) &&
        FilterPushdown.buildFilterStatement(
          fullSchema, filter, params.keepOriginalColumnNameCase).isDefined)
    val ansiEnabled = SparkSession.active.conf.getOption("spark.sql.ansi.enabled")
      .exists(_.equalsIgnoreCase("true"))
    if (supported.nonEmpty && ansiEnabled) {
      SnowflakeScanBuilder.log.warn("Push-down operation has not been verified in ANSI mode, " +
        "there may be some minor differences between pushed logic and non-pushed.")
    }
    pushed = supported
    unsupported
  }

  override def pushedFilters(): Array[Filter] = pushed

  override def pushLimit(limit: Int): Boolean = {
    this.limit = Some(limit)
    true
  }

  override def build(): Scan = {
    // A scan without columns (e.g. count(*)) still reads every column
    val readSchema = requiredSchema.filter(_.nonEmpty).getOrElse(fullSchema)
    SnowflakeScan(tableName, params, fullSchema, readSchema, pushed, limit)
  }
}

private object SnowflakeScanBuilder {
  private val log = LoggerFactory.getLogger(classOf[SnowflakeScanBuilder])
}

private[snowflake] case class SnowflakeScan(
    tableName: String,
    params: MergedParameters,
    fullSchema: StructType,
    outputSchema: StructType,
    pushedFilters: Array[Filter],
    limit: Option[Int])
  extends Scan with Batch {

  override def readSchema(): StructType = outputSchema

  override def toBatch: Batch = this

  /** The SELECT sent to Snowflake. */
  def statement: SnowflakeSQLStatement = {
    val columnList = outputSchema.fieldNames
      .map(col =>
        if (params.keepOriginalColumnNameCase) Utils.quotedNameIgnoreCase(col)
        else Utils.ensureQuoted(col))
      .mkString(", ")
    val tableNameOrSubquery: StatementElement = params.table
      .map(_.toStatement)
      .getOrElse(ConstantString("(" + params.query.get + ")"))
    val whereClause = FilterPushdown.buildWhereStatement(
      fullSchema, pushedFilters, params.keepOriginalColumnNameCase)
    val select =
      ConstantString("SELECT") + columnList + "FROM" + tableNameOrSubquery + whereClause
    limit.fold(select)(n => select + s"LIMIT $n")
  }

  override def description(): String =
    s"SnowflakeScan $tableName [${statement.statementString}]"

  // Planning runs the query, so do it at most once per scan
  private lazy val planned: (Array[InputPartition], PartitionReaderFactory) = {
    val spark = SparkSession.active
    SnowflakeQueryExecutor.checkApplicationOpen(spark.sparkContext)
    if (params.useCopyUnload) {
      val result = SnowflakeQueryExecutor.executeUnload(
        spark.sqlContext, params, statement, outputSchema)
      val partitions = SnowflakeRDD
        .groupFiles(result.source.fileNames, result.source.expectedPartitionCount)
        .zipWithIndex
        .map { case (files, index) => SnowflakeStageInputPartition(files, index) }
      (partitions.toArray[InputPartition],
        SnowflakeStageReaderFactory(outputSchema, result.format, result.source.downloadFile))
    } else {
      val result = SnowflakeQueryExecutor.executeArrow(spark.sparkContext, params, statement)
      val partitions = result.resultSets.zipWithIndex.map {
        case (resultSet, index) => SnowflakeArrowInputPartition(resultSet, index)
      }
      (partitions.toArray[InputPartition],
        SnowflakeArrowReaderFactory(outputSchema, params.proxyInfo, result.queryID,
          params.sfFullURL))
    }
  }

  override def planInputPartitions(): Array[InputPartition] = planned._1

  override def createReaderFactory(): PartitionReaderFactory = planned._2
}

private[snowflake] case class SnowflakeArrowInputPartition(
    resultSet: SnowflakeResultSetSerializable, index: Int)
  extends InputPartition

private[snowflake] case class SnowflakeStageInputPartition(fileNames: List[String], index: Int)
  extends InputPartition

private[snowflake] case class SnowflakeArrowReaderFactory(
    schema: StructType,
    proxyInfo: Option[ProxyInfo],
    queryID: String,
    sfFullURL: String)
  extends PartitionReaderFactory {

  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    SparkConnectorContext.recordConfig()
    val p = partition.asInstanceOf[SnowflakeArrowInputPartition]
    new IteratorPartitionReader(ResultIterator[InternalRow](
      schema, p.resultSet, p.index, proxyInfo, queryID, sfFullURL))
  }
}

private[snowflake] case class SnowflakeStageReaderFactory(
    schema: StructType,
    format: SupportedFormat,
    downloadFile: String => InputStream)
  extends PartitionReaderFactory {

  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    val p = partition.asInstanceOf[SnowflakeStageInputPartition]
    val lines = SnowflakeRDD.readFiles(format, p.index, p.fileNames, downloadFile)
    new IteratorPartitionReader(format match {
      case SupportedFormat.JSON => JsonConverter.convert[InternalRow](lines, schema)
      case _ => CSVConverter.convert[InternalRow](lines, schema)
    })
  }
}

private class IteratorPartitionReader(rows: Iterator[InternalRow])
  extends PartitionReader[InternalRow] {

  private var current: InternalRow = _

  override def next(): Boolean = {
    if (rows.hasNext) {
      current = rows.next()
      true
    } else {
      false
    }
  }

  override def get(): InternalRow = current

  // ResultIterator closes its result set on task completion
  override def close(): Unit = ()
}
