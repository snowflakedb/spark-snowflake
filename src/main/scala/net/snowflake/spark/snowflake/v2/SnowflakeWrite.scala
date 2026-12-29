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

import java.io._
import java.nio.charset.StandardCharsets

import net.snowflake.spark.snowflake._
import net.snowflake.spark.snowflake.DefaultJDBCWrapper.DataBaseOperations
import net.snowflake.spark.snowflake.Parameters.MergedParameters
import net.snowflake.spark.snowflake.io.{CloudStorage, CloudStorageOperations, FileUploadResult, StageUploadContext, SupportedFormat}
import net.snowflake.spark.snowflake.io.SupportedFormat.SupportedFormat
import org.apache.spark.TaskContext
import org.apache.spark.sql.{DataFrame, Row, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow}
import org.apache.spark.sql.connector.write._
import org.apache.spark.sql.snowflake.SnowflakeV2SparkUtils
import org.apache.spark.sql.types.StructType
import org.slf4j.LoggerFactory

import scala.util.Random
import scala.util.control.NonFatal

/**
 * A DSv2 write to the dbtable of `params`. INSERT OVERWRITE truncates first; what an overwrite
 * does to the table (truncate in place, or load a staging table and swap it in) follows `params`.
 *
 * @param tableName the table name shown in plans
 */
private[snowflake] class SnowflakeWriteBuilder(
    tableName: String,
    params: MergedParameters,
    dataSchema: StructType,
    jdbcWrapper: JDBCWrapper)
  extends WriteBuilder with SupportsTruncate {

  private var truncateFirst = false

  override def truncate(): WriteBuilder = {
    truncateFirst = true
    this
  }

  override def build(): Write = new SnowflakeWrite(tableName, params, dataSchema,
    if (truncateFirst) SaveMode.Overwrite else SaveMode.Append, jdbcWrapper)
}

private[snowflake] class SnowflakeWrite(
    tableName: String,
    params: MergedParameters,
    dataSchema: StructType,
    saveMode: SaveMode,
    jdbcWrapper: JDBCWrapper)
  extends Write {

  override def description(): String = s"SnowflakeWrite $tableName (${
    if (saveMode == SaveMode.Overwrite) "truncate and load" else "append"})"

  override def toBatch: BatchWrite =
    new SnowflakeBatchWrite(params, dataSchema, saveMode, jdbcWrapper)
}

/**
 * Tasks upload their rows to a temp stage; commit loads the uploaded files into the table with
 * COPY INTO. The temp stage belongs to the session that created it, so the driver keeps that
 * connection open from createBatchWriterFactory until commit or abort.
 *
 * @param saveMode Append or Overwrite from Spark's DSv2 write; any mode from DefaultSource's save,
 *                 which COPY INTO and the table creation follow as they always have
 */
private[snowflake] class SnowflakeBatchWrite(
    params: MergedParameters,
    dataSchema: StructType,
    saveMode: SaveMode,
    jdbcWrapper: JDBCWrapper)
  extends BatchWrite {

  private val log = LoggerFactory.getLogger(getClass)

  private case class DriverState(conn: ServerConnection, stage: String, format: SupportedFormat,
                                 uploadSchema: StructType, startTime: Long)

  @volatile private var state: Option[DriverState] = None

  override def createBatchWriterFactory(info: PhysicalWriteInfo): DataWriterFactory = {
    if (params.table.isEmpty) {
      throw new IllegalArgumentException(
        "For save operations you must specify a Snowflake table name with the 'dbtable' parameter")
    }
    val format = SnowflakeWriteFormat.prepareWrite(dataSchema, params, jdbcWrapper)
    val columnIndices = SnowflakeWriteFormat.columnMapIndices(dataSchema, params)
    val projected = columnIndices.fold(dataSchema)(ix => StructType(ix.map(dataSchema(_))))
    val uploadSchema =
      if (format == SupportedFormat.PARQUET) {
        SnowflakeWriteFormat.mapColumn(projected, params, snowflakeStyle = true)
      } else {
        projected
      }

    val conn = jdbcWrapper.getConnector(params)
    try {
      Utils.genPrologueSql(params).foreach(x => x.execute(params.bindVariableEnabled)(conn))
      val (storage, stage) = CloudStorageOperations.createStorageClient(
        params, conn, tempStage = true, params.snowflakeStage, "load")
      val directory = Random.alphanumeric take 10 mkString ""
      val context = storage.prepareUpload(
        info.numPartitions(), format, uploadSchema, compress = true, directory)
      state = Some(DriverState(conn, stage, format, uploadSchema, System.currentTimeMillis()))
      SnowflakeDataWriterFactory(storage, context, dataSchema, columnIndices, params,
        SparkSession.active.sessionState.conf.sessionLocalTimeZone)
    } catch {
      case th: Throwable =>
        conn.close()
        throw th
    }
  }

  override def commit(messages: Array[WriterCommitMessage]): Unit = {
    val s = state.getOrElse(throw new IllegalStateException("Write was not started"))
    try {
      val results = messages.collect { case m: SnowflakeWriterCommitMessage => m.result }.toList
      net.snowflake.spark.snowflake.io.loadUploadedFiles(
        SparkSession.active.sqlContext, s.conn, s.uploadSchema, saveMode,
        params, s.stage, s.format, results, s.startTime)
    } finally {
      close(s)
    }
  }

  override def abort(messages: Array[WriterCommitMessage]): Unit = {
    log.info("Aborting Snowflake write")
    state.foreach(close)
  }

  private def close(s: DriverState): Unit = {
    state = None
    try SnowflakeTelemetry.send(s.conn.getTelemetry) finally s.conn.close()
  }
}

private[snowflake] object SnowflakeBatchWrite {

  /**
   * Writes `data` with the DSv2 write itself, for writes Spark doesn't plan as DSv2 writes:
   * DefaultSource's save with its save mode, and inserts into a table created with USING
   * snowflake. Runs the job as Spark's DSv2 write does: each task writes and commits its rows,
   * then the driver commits, or aborts if any task fails.
   */
  private[snowflake] def run(
      data: DataFrame, params: MergedParameters, saveMode: SaveMode, jdbcWrapper: JDBCWrapper)
  : Unit = {
    val batch = new SnowflakeBatchWrite(params, data.schema, saveMode, jdbcWrapper)
    // Without partitions nothing is uploaded, and commit follows skip_write_when_writing_empty_
    // dataframe: it skips COPY INTO, or still creates or overwrites the table
    val rdd = data.queryExecution.toRdd
    val factory = batch.createBatchWriterFactory(new PhysicalWriteInfo {
      override def numPartitions(): Int = rdd.partitions.length
    })
    val messages = try {
      data.sparkSession.sparkContext.runJob(rdd,
        (context: TaskContext, partition: Iterator[InternalRow]) => {
          val writer = factory.createWriter(context.partitionId(), context.taskAttemptId())
          try {
            partition.foreach(writer.write)
            writer.commit()
          } catch {
            case th: Throwable =>
              try writer.abort() catch { case NonFatal(e) => th.addSuppressed(e) }
              throw th
          } finally {
            writer.close()
          }
        })
    } catch {
      case th: Throwable =>
        batch.abort(Array.empty)
        throw th
    }
    batch.commit(messages)
  }
}

private[snowflake] case class SnowflakeWriterCommitMessage(result: FileUploadResult)
  extends WriterCommitMessage

private[snowflake] case class SnowflakeDataWriterFactory(
    storage: CloudStorage,
    context: StageUploadContext,
    dataSchema: StructType,
    columnIndices: Option[Array[Int]],
    params: MergedParameters,
    timeZoneId: String)
  extends DataWriterFactory {

  override def createWriter(partitionId: Int, taskId: Long): DataWriter[InternalRow] =
    new SnowflakeDataWriter(this, partitionId)
}

/**
 * Converts the rows of one task to the upload format and spills them to a local file, then
 * uploads them as one stage file on commit, reusing the DSv1 per-partition upload (retries,
 * backoff, abandoning partial files).
 */
private[snowflake] class SnowflakeDataWriter(
    factory: SnowflakeDataWriterFactory, partitionId: Int)
  extends DataWriter[InternalRow] {

  import factory._

  private val toRow = CatalystTypeConverters.createToScalaConverter(dataSchema)
  private val projectedSchema =
    columnIndices.fold(dataSchema)(ix => StructType(ix.map(dataSchema(_))))
  private val stringRows = context.format != SupportedFormat.PARQUET
  private val jsonWriter = context.format match {
    case SupportedFormat.JSON =>
      Some(new SnowflakeV2SparkUtils.JsonRowWriter(
        SnowflakeWriteFormat.prepareSchemaForJson(projectedSchema), timeZoneId))
    case _ => None
  }
  private val convert =
    SnowflakeDataWriter.converter(context.format, projectedSchema, params, jsonWriter)

  private val spill = new SpillFile(stringRows)

  override def write(record: InternalRow): Unit = {
    val row = toRow(record).asInstanceOf[Row]
    val projected = columnIndices.fold(row)(ix => Row.fromSeq(ix.map(row.get)))
    spill.add(convert(projected))
  }

  override def commit(): WriterCommitMessage =
    SnowflakeWriterCommitMessage(
      storage.uploadTaskPartition(spill.readBack(), context, partitionId))

  override def abort(): Unit = close()

  override def close(): Unit = {
    try jsonWriter.foreach(_.close()) finally spill.delete()
  }
}

private[snowflake] object SnowflakeDataWriter {
  /**
   * Converts a row to what the upload of format expects: a CSV or JSON line, or the row itself
   * for Parquet.
   */
  private[snowflake] def converter(
      format: SupportedFormat,
      schema: StructType,
      params: MergedParameters,
      jsonWriter: Option[SnowflakeV2SparkUtils.JsonRowWriter]): Row => Any = format match {
    case SupportedFormat.CSV =>
      val functions = SnowflakeWriteFormat.genConversionFunctions(schema, params)
      row => row.toSeq.zip(functions).map { case (element, func) => func(element) }.mkString("|")
    case SupportedFormat.JSON =>
      val jsonSchema = SnowflakeWriteFormat.prepareSchemaForJson(schema)
      val functions = SnowflakeWriteFormat.genConversionFunctionsForJson(schema, params)
      val toInternal = CatalystTypeConverters.createToCatalystConverter(jsonSchema)
      val json = jsonWriter.getOrElse(
        throw new IllegalArgumentException("JSON conversion needs a JsonRowWriter"))
      row => json.toJson(toInternal(Row.fromSeq(
        row.toSeq.zip(functions).map { case (element, func) => func(element) }))
        .asInstanceOf[InternalRow])
    case SupportedFormat.PARQUET =>
      row => row
  }
}

/** Rows of one task, written to a local file and read back once for upload. */
private class SpillFile(stringRows: Boolean) {

  private val file = SnowflakeV2SparkUtils.createLocalTempFile("snowflake-upload-")
  private var out: DataOutputStream =
    new DataOutputStream(new BufferedOutputStream(new FileOutputStream(file), 1 << 16))
  private var objects: ObjectOutputStream = if (stringRows) null else new ObjectOutputStream(out)
  private var in: DataInputStream = _
  private var count: Long = 0

  def add(element: Any): Unit = {
    if (stringRows) {
      val bytes = element.asInstanceOf[String].getBytes(StandardCharsets.UTF_8)
      out.writeInt(bytes.length)
      out.write(bytes)
    } else {
      objects.writeObject(element)
      // Don't keep every row alive in the stream's back-reference table
      if (count % 1000 == 999) objects.reset()
    }
    count += 1
  }

  def readBack(): Iterator[Any] = {
    closeOutput()
    in = new DataInputStream(new BufferedInputStream(new FileInputStream(file), 1 << 16))
    val objectsIn = if (stringRows || count == 0) null else new ObjectInputStream(in)
    val total = count
    new Iterator[Any] {
      private var remaining = total
      override def hasNext: Boolean = remaining > 0
      override def next(): Any = {
        if (remaining <= 0) throw new NoSuchElementException()
        remaining -= 1
        if (stringRows) {
          val bytes = new Array[Byte](in.readInt())
          in.readFully(bytes)
          new String(bytes, StandardCharsets.UTF_8)
        } else {
          objectsIn.readObject()
        }
      }
    }
  }

  private def closeOutput(): Unit = {
    if (objects != null) objects.close()
    if (out != null) out.close()
    objects = null
    out = null
  }

  def delete(): Unit = {
    try {
      closeOutput()
      if (in != null) in.close()
      in = null
    } finally {
      file.delete()
    }
  }
}
