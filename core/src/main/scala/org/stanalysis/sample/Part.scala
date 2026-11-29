package org.stanalysis.sample

import org.stanalysis.cli.Partition
import org.stanalysis.common.util.STOptions
import org.stanalysis.core.partitioner.IndexHelper
import org.stanalysis.io.formatv1.csv.CSVFeatureReader
import org.stanalysis.io.formatv1.function.{SpatialFileRDD, SpatialWriter}

object Part extends SparkEnvSet{
  def main(args: Array[String]): Unit = {
    val sc = sparkSession("st-analysis-PART-index-all")
      .sparkContext
    val opts = new STOptions(false)
    val inputPath = "data/OSM2015_all_nodes.csv/OSM2015_all_nodes.csv"
    val outputPath = "data/part"
    opts.set(SpatialFileRDD.InputFormat, "point(0,1)")
    opts.set(CSVFeatureReader.FieldSeparator, "\t")
//    opts.set(IndexHelper.PartitionCriterionThreshold, "Fixed(4)")
    opts.set(SpatialWriter.OverwriteOutput, true)
    opts.set(IndexHelper.PartitionerType, "grid")
    opts.set(IndexHelper.BalancedPartitioning, false)
    Partition.run(opts, Array[String](inputPath), Array[String](outputPath), sc)
  }
}
