
package org.stanalysis.io.formatv2.gpxv2

import org.stanalysis.io.formatv2.function.SpatialFilePartition2
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FSDataInputStream, Path}
import org.apache.spark.SparkConf
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read.{InputPartition, PartitionReader, PartitionReaderFactory}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.SerializableConfiguration

case class GPXPartitionReaderFactory(sqlConf: SQLConf,
                                     sparkConf: SparkConf,
                                     broadcastedConf: Broadcast[SerializableConfiguration],
                                     dataSchema: StructType,
                                     parsedOptions: Map[String, String])
  extends PartitionReaderFactory with Logging {

  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    val spartition = partition.asInstanceOf[SpatialFilePartition2]
    val conf: Configuration = broadcastedConf.value.value
    val path = new Path(spartition.filePath)
    val fileSystem = path.getFileSystem(conf)
    val fileIn: FSDataInputStream = fileSystem.open(path)
    val gpxReader = new GPXReader2(fileIn, spartition.filePath)
    new PartitionReader[InternalRow] {
      var currentValue: InternalRow = _
      override def next(): Boolean = {
        if (!gpxReader.hasNext) {
          currentValue = null
          false
        } else {
          currentValue = gpxReader.next()
          true
        }
      }

      override def get(): InternalRow = currentValue

      override def close(): Unit = gpxReader.close
    }
  }
}
