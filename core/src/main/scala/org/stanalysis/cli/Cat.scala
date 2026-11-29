
package org.stanalysis.cli

import org.stanalysis.ReadWriteMixinFunctions
import org.stanalysis.common.util.{OperationMetadata, OperationParam, STOptions}
import org.stanalysis.io.formatv1.function.{SpatialFileRDD, SpatialOutputFormat, SpatialWriter}
import org.apache.spark.SparkContext
import org.apache.spark.internal.Logging

import java.util


@OperationMetadata(
  shortName =  "cat",
  description = "Writes a file to the output. Used to convert file format",
  inputArity = "1",
  outputArity = "1",
  inheritParams = Array(classOf[SpatialFileRDD], classOf[SpatialOutputFormat])
)
object Cat extends CLIOperation with Logging {

  @OperationParam(description = "Number of partitions in the output", defaultValue = "Same as input")
  val NumPartitions = "numpartitions"

  override def addDependentClasses(opts: STOptions, classes: util.Stack[Class[_]]): Unit = {
    super.addDependentClasses(opts, classes)
    if (opts.contains(SpatialWriter.OutputFormat)) {
      classes.push(SpatialWriter.getFeatureWriterClass(opts.getString(SpatialWriter.OutputFormat)))
    }
  }

  override def run(opts: STOptions, inputs: Array[String], outputs: Array[String], sc: SparkContext): Any = {
    // Read the input features and create pairs to be able to use Hadoop output format
    var features = sc.spatialFile(inputs(0), opts)
    // Store to the output
    val oFormat = opts.getString(SpatialWriter.OutputFormat, opts.getString(SpatialFileRDD.InputFormat))
    val outputPartitions = opts.get(NumPartitions)
    if (outputPartitions.isDefined)
      features = features.coalesce(outputPartitions.get.toInt)
    features.writeSpatialFile(outputs(0), oFormat, opts)
  }
}
