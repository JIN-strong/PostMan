package org.stanalysis.cli

import org.stanalysis.common.util.{OperationMetadata, STOptions}
import org.stanalysis.core.partitioner.rtree.AbstractRTreeBBPartitioner.RRStarTreeBBPartitioner
import org.stanalysis.core.partitioner.{IndexHelper, SpatialPartitioner}
import org.stanalysis.core.spatialType.IFeature
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.stanalysis.io.formatv1.function.ReadWriteMixin.ReadWriteMixinFunctions
import org.stanalysis.io.formatv1.function.SpatialReader.dataFrameToSpatialRDD
import org.stanalysis.io.formatv1.function.{SpatialFileRDD, SpatialOutputFormat, SpatialWriter}
import org.apache.spark.SparkContext
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession

import java.io.{IOException, PrintStream}
import java.util

/**
 * Builds an index over a set of features that can be either stored to disk or kept as an RDD.
 */
@OperationMetadata(
  shortName = "part",
  description = "Builds distributed spatial index partitions",
  inputArity = "+",
  outputArity = "1",
  inheritParams = Array(classOf[SpatialFileRDD], classOf[SpatialOutputFormat], classOf[RRStarTreeBBPartitioner])
)
object Partition extends CLIOperation with Logging {

  override def printUsage(out: PrintStream): Unit = {
    val partitioners: Map[String, Class[_ <: SpatialPartitioner]] = IndexHelper.partitioners
    out.println("The available indexes are:")
    partitioners.foreach(kv => {
      val indexerMetadata = kv._2.getAnnotation(classOf[SpatialPartitioner.Metadata])
      out.println(s"- ${kv._1}: ${indexerMetadata.description}")
    })
  }

  override def addDependentClasses(opts: STOptions, classes: util.Stack[Class[_]]): Unit = {
    super.addDependentClasses(opts, classes)
    classes.push(IndexHelper.getClass)
  }

  @throws(classOf[IOException])
  override def run(opts: STOptions, inputs: Array[String], outputs: Array[String], sc: SparkContext): Any = {
    val gIndex = opts.getString(IndexHelper.PartitionerType, "rstree-b")
    val partitionerClass: Class[_ <: SpatialPartitioner] = IndexHelper.partitioners(gIndex)

    val features: SpatialRDD = if (opts.getString(SpatialFileRDD.InputFormat) == "geoparquet") {
      log.warn("The geoparquet storage format does not support limiting the file storage size in partitions. The file storage size is calculated based on the size before serialization.")
      val df = SparkSession.getActiveSession.get.read.format("geoparquet").load(inputs: _*)
      dataFrameToSpatialRDD(df)
    } else {
      val rdds = inputs.zipWithIndex.map { case (input, index) =>
        sc.spatialFile(input, opts.retainIndex(index))
      }
      if (rdds.length == 1) rdds.head else sc.union(rdds)
    }

    val partitionedFeatures = IndexHelper.partitionFeatures2(
      features,
      partitionerClass,
      if (opts.getString(SpatialWriter.OutputFormat) == "geoparquet") { feature: IFeature => feature.getStorageSize } else {
        new FeatureWriterSize(opts)
      },
      opts
    )

    IndexHelper.saveIndex2(partitionedFeatures, outputs(0), opts)
  }

}
