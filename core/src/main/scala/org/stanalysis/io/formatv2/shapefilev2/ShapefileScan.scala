
package org.stanalysis.io.formatv2.shapefilev2

import org.stanalysis.common.enums.SpatialPredicate
import org.stanalysis.io.formatv2.function.{SpatialFilePartition2, SpatialFilePartitioner, SupportsSpatialFilterPushDown}
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.SerializableConfiguration
import org.locationtech.jts.geom.Envelope

import java.util.OptionalLong
import scala.collection.JavaConverters._

case class ShapefileScan(sparkSession: SparkSession,
                         files: Array[String],
                         dataSchema: StructType,
                         requiredColumns: StructType,
                         options: CaseInsensitiveStringMap,
                         partitionFilters: Seq[Expression] = Seq.empty,
                         dataFilters: Seq[Expression] = Seq.empty)
  extends Scan with Batch with SupportsReportStatistics with SupportsSpatialFilterPushDown with Logging {

  private lazy val partitions: Array[SpatialFilePartition2] = {
    val t1 = System.nanoTime()
    val caseSensitiveMap = options.asCaseSensitiveMap.asScala.toMap
    val hadoopConf = sparkSession.sessionState.newHadoopConfWithOptions(caseSensitiveMap)
    val fileSystem: FileSystem = new Path(files.head).getFileSystem(hadoopConf)

    var p: Iterator[SpatialFilePartition2] = new SpatialFilePartitioner(fileSystem, files.map(p => new Path(p)).iterator,
      Array(".shp", ".zip"), recursive = true, skipHidden = true, useMaster = true, splitFiles = _ => false)
    //    if (spatialFilter != null)
    //      p = p.filter(x => x.mbr == null || x.mbr.intersectsEnvelope(spatialFilter))
    if (spatialFilter != null) {
      logWarning("Predicate push down currently only supports filtering of two-dimensional spatial relationships !")
      logWarning(s"Pushing down spatial filter $spatialFilter with predicate $spatialPredicate")
      p = spatialPredicate match {
        case SpatialPredicate.COVERS =>
          p.filter(x => x.mbr == null || x.mbr.extractEnvelope().covers(spatialFilter))
        case SpatialPredicate.INTERSECTS =>
          p.filter(x => x.mbr == null || x.mbr.intersectsEnvelope(spatialFilter))
        case _ => p // Default behavior if the predicate is not recognized
      }
    }

    val ret = p.toArray
    val t2 = System.nanoTime()
    logInfo(s"Shapefile created ${ret.length} partitions in ${(t2 - t1) * 1E-9} seconds")
    ret
  }
  /** A geometry filter that was pushed down */
  var spatialFilter: Envelope = _
  var spatialPredicate: SpatialPredicate = _

  override def createReaderFactory(): PartitionReaderFactory = {
    val caseSensitiveMap = options.asCaseSensitiveMap.asScala.toMap
    // Hadoop Configurations are case sensitive.
    val hadoopConf = sparkSession.sessionState.newHadoopConfWithOptions(caseSensitiveMap)
    val broadcastedConf = sparkSession.sparkContext.broadcast(new SerializableConfiguration(hadoopConf))
    // The partition values are already truncated in `FileScan.partitions`.
    // We should use `readPartitionSchema` as the partition schema here.
    ShapefilePartitionReaderFactory(sparkSession.sessionState.conf,
      sparkSession.sparkContext.getConf,
      broadcastedConf,
      dataSchema, requiredColumns, options.asScala.toMap, spatialFilter)
  }

  override def toBatch: Batch = this

  override def equals(obj: Any): Boolean = obj match {
    case c: ShapefileScan => super.equals(c) && dataSchema == c.dataSchema && options == c.options &&
      spatialFilter == c.spatialFilter && spatialPredicate == c.spatialPredicate
    case _ => false
  }

  override def hashCode(): Int = super.hashCode()

  override def description(): String = {
    super.description()
  }

  // TODO apply column pruning, if possible
  override def readSchema(): StructType = dataSchema

  override def planInputPartitions(): Array[InputPartition] = partitions.toArray

  override def estimateStatistics(): Statistics = {
    val length = if (partitions.forall(_.length > 0)) partitions.map(_.length).sum else -1
    val numRecords = if (partitions.forall(_.numFeatures > 0)) partitions.map(_.numFeatures).sum else -1
    new Statistics {
      override def sizeInBytes(): OptionalLong = OptionalLong.of(length)

      override def numRows(): OptionalLong = OptionalLong.of(numRecords)
    }
  }

  override def pushDownSpatialFilter(envelope: Envelope, predicateType: SpatialPredicate): Unit = {
    logInfo(s"Spatial push-down filter ${envelope}")
    this.spatialFilter = envelope
    this.spatialPredicate = predicateType
  }

  // Returns whether the two given arrays of [[Filter]]s are equivalent.
  protected def equivalentFilters(a: Array[Filter], b: Array[Filter]): Boolean = {
    a.sortBy(_.hashCode()).sameElements(b.sortBy(_.hashCode()))
  }
}

