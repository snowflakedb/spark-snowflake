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

import java.util.{Locale, Set => JSet}

import scala.collection.JavaConverters._

import net.snowflake.spark.snowflake.{JDBCWrapper, Parameters}
import net.snowflake.spark.snowflake.Parameters.MergedParameters
import org.apache.spark.{Partition, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row, SaveMode, SparkSession, SQLContext}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.catalog.{SupportsRead, SupportsWrite, Table, TableCapability}
import org.apache.spark.sql.connector.read.{InputPartition, PartitionReaderFactory, ScanBuilder}
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, SupportsTruncate, V1Write, WriteBuilder}
import org.apache.spark.sql.sources.{BaseRelation, Filter, InsertableRelation, PrunedFilteredScan}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * The table of `format("snowflake")`: its dbtable, or its query. Reads use the DSv2 scan. Spark
 * sends a save with a save mode to DefaultSource, as the table doesn't report BATCH_WRITE; an
 * insert into a table created with USING snowflake writes through V1Write. Both run the DSv2
 * batch write (SnowflakeBatchWrite.run).
 *
 * @param options the options of the read or write, or the properties of a table created with
 *                USING snowflake
 */
private[snowflake] class SnowflakeTable(
    tableSchema: StructType,
    options: Map[String, String],
    jdbcWrapper: JDBCWrapper)
  extends Table with SupportsRead with SupportsWrite {

  private def params(more: CaseInsensitiveStringMap): MergedParameters =
    SnowflakeV2.parameters(SparkSession.active,
      SnowflakeTable.lowerCase(options) ++
        SnowflakeTable.lowerCase(more.asCaseSensitiveMap().asScala.toMap))

  override def name(): String = SnowflakeTable.name(options)

  override def schema(): StructType = tableSchema

  override def capabilities(): JSet[TableCapability] = Set(
    TableCapability.BATCH_READ, TableCapability.V1_BATCH_WRITE, TableCapability.TRUNCATE).asJava

  override def newScanBuilder(scanOptions: CaseInsensitiveStringMap): ScanBuilder =
    new SnowflakeScanBuilder(name(), params(scanOptions), tableSchema)

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder =
    new SnowflakeV1WriteBuilder(params(info.options()), jdbcWrapper)

  override def toString: String = s"SnowflakeTable(${name()})"
}

private[snowflake] object SnowflakeTable {

  private def lowerCase(options: Map[String, String]): Map[String, String] =
    options.map { case (k, v) => k.toLowerCase(Locale.ROOT) -> v }

  /** The name shown in plans: the dbtable, or that it reads a query. */
  def name(options: Map[String, String]): String = {
    val lower = lowerCase(options)
    lower.get(Parameters.PARAM_SF_DBTABLE)
      .orElse(lower.get(Parameters.PARAM_SF_QUERY).map(_ => "query"))
      .getOrElse("snowflake")
  }

  /**
   * The connector options in what Spark passes to getTable: the options of a read or write, or
   * the properties of a table created with USING snowflake, where the session catalog stores
   * OPTIONS with an "option." prefix.
   */
  def options(properties: Map[String, String]): Map[String, String] = {
    val prefix = "option."
    val (prefixed, plain) = properties.partition(_._1.toLowerCase(Locale.ROOT).startsWith(prefix))
    plain ++ prefixed.map { case (k, v) => k.substring(prefix.length) -> v }
  }

  /**
   * Fails a table without connection options before Spark creates or reads it. Spark's
   * saveAsTable with a DSv2 source passes the writer's options only to the write, so the
   * catalog table keeps none; on Spark 4, a table an earlier connector version created with
   * USING snowflake keeps its OPTIONS where Spark doesn't pass them to getTable.
   */
  def requireUrl(options: Map[String, String]): Unit =
    if (!options.keys.exists(k => k.equalsIgnoreCase(Parameters.PARAM_SF_URL) ||
      k.equalsIgnoreCase(Parameters.PARAM_CONNECTION_ID))) {
      throw new IllegalArgumentException(
        s"A snowflake URL must be provided with '${Parameters.PARAM_SF_URL}' parameter. A " +
          "table created by saveAsTable, or with USING snowflake by an earlier connector " +
          "version, has no connection options Spark passes to the connector: write with " +
          "save(), create the table with CREATE TABLE ... USING snowflake OPTIONS (...), or " +
          "set spark.sql.sources.useV1SourceList to snowflake to use DefaultSource's DSv1 " +
          "entry point")
    }
}

/**
 * The write of an insert into a table created with USING snowflake. Spark calls insert with
 * overwrite = false; INSERT OVERWRITE calls truncate first.
 */
private class SnowflakeV1WriteBuilder(params: MergedParameters, jdbcWrapper: JDBCWrapper)
  extends WriteBuilder with SupportsTruncate {

  private var truncateFirst = false

  override def truncate(): WriteBuilder = {
    truncateFirst = true
    this
  }

  override def build(): V1Write = new V1Write {
    override def description(): String = s"SnowflakeWrite ${params.table.getOrElse("")} (${
      if (truncateFirst) "truncate and load" else "append"})"

    override def toInsertableRelation: InsertableRelation = new InsertableRelation {
      override def insert(data: DataFrame, overwrite: Boolean): Unit =
        SnowflakeBatchWrite.run(data, params,
          if (truncateFirst || overwrite) SaveMode.Overwrite else SaveMode.Append, jdbcWrapper)
    }
  }
}

/**
 * DefaultSource's DSv1 entry point, for what Spark still resolves as a DSv1 relation: a table
 * created with USING snowflake on Spark 3.5, CREATE TEMPORARY VIEW ... USING snowflake, and
 * spark.sql.sources.useV1SourceList. It reads with the DSv2 scan and writes with the DSv2 batch
 * write.
 *
 * @param userSchema the schema the user gave, which is not checked against Snowflake
 */
private[snowflake] class SnowflakeSourceRelation(
    jdbcWrapper: JDBCWrapper,
    params: MergedParameters,
    userSchema: Option[StructType])(@transient val sqlContext: SQLContext)
  extends BaseRelation with PrunedFilteredScan with InsertableRelation {

  override lazy val schema: StructType =
    userSchema.getOrElse(SnowflakeV2.schema(params, jdbcWrapper))

  private def name: String = params.table.map(_.toString).getOrElse("query")

  // buildScan returns InternalRows
  override def needConversion: Boolean = false

  override def unhandledFilters(filters: Array[Filter]): Array[Filter] =
    new SnowflakeScanBuilder(name, params, schema).pushFilters(filters)

  override def buildScan(requiredColumns: Array[String], filters: Array[Filter]): RDD[Row] = {
    val builder = new SnowflakeScanBuilder(name, params, schema)
    builder.pruneColumns(StructType(requiredColumns.map(schema(_))))
    builder.pushFilters(filters)
    val batch = builder.build().toBatch
    val rows = new SnowflakeScanRDD(
      sqlContext.sparkContext, batch.planInputPartitions(), batch.createReaderFactory())
    // A scan without columns still reads every column (see SnowflakeScanBuilder.build)
    val output = if (requiredColumns.isEmpty) rows.map(_ => InternalRow.empty) else rows
    output.asInstanceOf[RDD[Row]]
  }

  override def insert(data: DataFrame, overwrite: Boolean): Unit =
    SnowflakeBatchWrite.run(data, params,
      if (overwrite) SaveMode.Overwrite else SaveMode.Append, jdbcWrapper)

  override def toString: String = s"SnowflakeSourceRelation($name)"
}

private case class SnowflakeScanPartition(index: Int, input: InputPartition) extends Partition

/** The rows of a DSv2 scan's input partitions, one RDD partition each. */
private class SnowflakeScanRDD(
    sc: org.apache.spark.SparkContext,
    inputPartitions: Array[InputPartition],
    readerFactory: PartitionReaderFactory)
  extends RDD[InternalRow](sc, Nil) {

  override protected def getPartitions: Array[Partition] =
    inputPartitions.zipWithIndex.map { case (p, i) => SnowflakeScanPartition(i, p): Partition }

  override def compute(split: Partition, context: TaskContext): Iterator[InternalRow] = {
    val reader = readerFactory.createReader(split.asInstanceOf[SnowflakeScanPartition].input)
    context.addTaskCompletionListener[Unit](_ => reader.close())
    new Iterator[InternalRow] {
      private var fetched = false
      private var more = false
      override def hasNext: Boolean = {
        if (!fetched) {
          more = reader.next()
          fetched = true
        }
        more
      }
      override def next(): InternalRow = {
        if (!hasNext) throw new NoSuchElementException()
        fetched = false
        reader.get()
      }
    }
  }
}
