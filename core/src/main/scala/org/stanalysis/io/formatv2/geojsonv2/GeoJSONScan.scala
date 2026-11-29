
package org.stanalysis.io.formatv2.geojsonv2

import org.stanalysis.io.formatv2.function.{SpatialFilePartition2, SpatialFilePartitioner}
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.connector.read.{Batch, InputPartition, PartitionReaderFactory, Scan}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.SerializableConfiguration

import scala.collection.JavaConverters._

case class GeoJSONScan(sparkSession: SparkSession,
                       files: Array[String],
                       dataSchema: StructType,
                       requiredColumns: StructType,
                       options: CaseInsensitiveStringMap,
                       partitionFilters: Seq[Expression] = Seq.empty,
                       dataFilters: Seq[Expression] = Seq.empty)
  extends Scan with Batch with Logging {

  override def readSchema(): StructType = dataSchema

  override def planInputPartitions(): Array[InputPartition] = partitions.toArray

  override def createReaderFactory(): PartitionReaderFactory = {
    val caseSensitiveMap = options.asCaseSensitiveMap.asScala.toMap
    // Hadoop Configurations are case sensitive.
    val hadoopConf = sparkSession.sessionState.newHadoopConfWithOptions(caseSensitiveMap)
    val broadcastedConf = sparkSession.sparkContext.broadcast(new SerializableConfiguration(hadoopConf))
    // The partition values are already truncated in `FileScan.partitions`.
    // We should use `readPartitionSchema` as the partition schema here.
    GeoJSONPartitionReaderFactory(sparkSession.sessionState.conf,
      sparkSession.sparkContext.getConf, broadcastedConf, dataSchema, requiredColumns, options.asScala.toMap)
  }

  override def toBatch: Batch = this

  override def equals(obj: Any): Boolean = obj match {
    case c: GeoJSONScan => super.equals(c) && dataSchema == c.dataSchema && options == c.options
    case _ => false
  }

  private lazy val partitions: Array[SpatialFilePartition2] = {
    val t1 = System.nanoTime()
    val caseSensitiveMap = options.asCaseSensitiveMap.asScala.toMap
    val hadoopConf = sparkSession.sessionState.newHadoopConfWithOptions(caseSensitiveMap)
    // Disable cache to ensure that it uses the given configuration including the [min, max] split size
    val path = new Path(files.head)
    val scheme = path.toUri.getScheme
    hadoopConf.setBoolean(s"fs.${if (scheme == null) "file" else scheme}.impl.disable.cache", true)
    val fileSystem: FileSystem = path.getFileSystem(hadoopConf)

    val p: Iterator[SpatialFilePartition2] = new SpatialFilePartitioner(fileSystem, files.map(p => new Path(p)).iterator,
      GeoJSONTable.extensions, recursive = true, skipHidden = true, useMaster = true)
    val ret = p.toArray
    val t2 = System.nanoTime()
    logInfo(s"GeoJSON created ${ret.length} partitions in ${(t2-t1)*1E-9} seconds")
    ret
  }
}
