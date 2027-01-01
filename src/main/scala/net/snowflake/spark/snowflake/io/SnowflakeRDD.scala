package net.snowflake.spark.snowflake.io

import java.io.InputStream

import net.snowflake.spark.snowflake.SparkConnectorContext
import net.snowflake.spark.snowflake.io.SupportedFormat.SupportedFormat
import org.apache.spark.{Partition, SparkContext, TaskContext}
import org.apache.spark.rdd.RDD

class SnowflakeRDD(sc: SparkContext,
                   fileNames: List[String],
                   format: SupportedFormat,
                   downloadFile: String => InputStream,
                   expectedPartitionCount: Int)
    extends RDD[String](sc, Nil) {

  override def compute(split: Partition,
                       context: TaskContext): Iterator[String] = {
    val snowflakePartition = split.asInstanceOf[SnowflakePartition]
    SnowflakeRDD.readFiles(
      format, snowflakePartition.index, snowflakePartition.fileNames, downloadFile)
  }

  override protected def getPartitions: Array[Partition] =
    SnowflakeRDD.groupFiles(fileNames, expectedPartitionCount)
      .zipWithIndex
      .map {
        case (names, index) => SnowflakePartition(names, id, index)
      }
      .toArray

}

private[snowflake] object SnowflakeRDD {

  private val MIN_FILES_PER_PARTITION = 2
  private val MAX_FILES_PER_PARTITION = 10

  /** Groups unloaded files into partitions; an empty result still gets one empty partition. */
  def groupFiles(fileNames: List[String], expectedPartitionCount: Int): Seq[List[String]] = {
    var fileCountPerPartition =
      Math.max(
        MIN_FILES_PER_PARTITION,
        (fileNames.length + expectedPartitionCount / 2) / expectedPartitionCount
      )
    fileCountPerPartition = Math.min(MAX_FILES_PER_PARTITION, fileCountPerPartition)
    val fileCount = fileNames.length
    val partitionCount = (fileCount + fileCountPerPartition - 1) / fileCountPerPartition
    logger.info(s"""${SnowflakeResultSetRDD.MASTER_LOG_PREFIX}: Total statistics:
         | fileCount=$fileCount filePerPartition=$fileCountPerPartition
         | actualPartitionCount=$partitionCount
         | expectedPartitionCount=$expectedPartitionCount
         |""".stripMargin.filter(_ >= ' '))

    if (fileNames.nonEmpty) fileNames.grouped(fileCountPerPartition).toSeq
    else Seq(fileNames)
  }

  /** Reads the records of the given unloaded files. Called on an executor. */
  def readFiles(format: SupportedFormat,
                partitionIndex: Int,
                fileNames: List[String],
                downloadFile: String => InputStream): Iterator[String] = {
    // Log system configuration on executor
    SparkConnectorContext.recordConfig()

    val stringIterator = new SFRecordReader(format, partitionIndex)
    stringIterator.setDownloadFunction(downloadFile)

    fileNames.foreach(name => {
      stringIterator.addFileName(name)
    })

    logger.info(
      s"""${SnowflakeResultSetRDD.WORKER_LOG_PREFIX}: Start reading
         | partition ID:$partitionIndex
         | totalFileCount=${fileNames.size}
         |""".stripMargin.filter(_ >= ' '))

    stringIterator
  }
}

private case class SnowflakePartition(fileNames: List[String],
                                      rddId: Int,
                                      index: Int)
    extends Partition {

  override def hashCode(): Int = 31 * (31 + rddId) + index

  override def equals(other: Any): Boolean = super.equals(other)
}
