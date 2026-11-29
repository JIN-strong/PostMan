
package org.stanalysis.cli

import org.stanalysis.ReadWriteMixinFunctions
import org.stanalysis.common.util.{OperationMetadata, OperationParam, STOptions}
import org.stanalysis.core.spatialType.{EnvelopeNDLite, IFeature}
import org.stanalysis.core.statistics.{HistogramOP, UniformHistogram}
import org.stanalysis.core.utils.SpatialDataTypes.{JavaSpatialRDD, SpatialRDD}
import org.stanalysis.io.formatv1.function.{SpatialFileRDD, SpatialOutputFormat}
import org.apache.spark.SparkContext
import org.apache.spark.internal.Logging

import java.io.{IOException, PrintStream}
import scala.annotation.varargs

/**
 * Computes the histogram of an input file.
 */
@OperationMetadata(
  shortName =  "histogram",
  description = "Computes a uniform histogram for a geometry file",
  inputArity = "1",
  outputArity = "1",
  inheritParams = Array(classOf[SpatialFileRDD], classOf[SpatialOutputFormat])
)
object Histogram extends CLIOperation with Logging {

  /**
   * Number of buckets in the histogram
   */
  @OperationParam(
    description = "Total number of buckets in the histogram",
    defaultValue = "1000"
  )
  val NumBuckets = "numbuckets"

  @OperationParam(
    description = "Include zeros in the output",
    defaultValue = "false"
  )
  val IncludeZeros = "includezeros"

  @OperationParam(
    description = "Type of histogram {simple, euler}",
    defaultValue = "simple"
  )
  val HistogramType = "histogramtype"

  @OperationParam(
    description = "The value to compute in the histogram {count, size, writesize}",
    defaultValue = "count"
  )
  val HistogramValue = "histogramvalue"

  @OperationParam(
    description = "Method to compute the histogram {onepass, onehalfpass, twopasses, sparse}",
    defaultValue = "twopasses"
  )
  val ComputationMethod = "method"

  @varargs def computePointWriteSizeHistogram(features: SpatialRDD, mbb: EnvelopeNDLite, opts: STOptions, numBuckets: Int*):
  UniformHistogram = {
    val sizeFunction = new FeatureWriterSize(opts)
    HistogramOP.computeHistogram(features, sizeFunction, HistogramOP.TwoPass, HistogramOP.PointHistogram, numBuckets:_*).asInstanceOf[UniformHistogram]
  }

  @varargs def computePointWriteSizeHistogram(features: JavaSpatialRDD, mbb: EnvelopeNDLite, opts: STOptions, numBuckets: Int*):
  UniformHistogram =
    computePointWriteSizeHistogram(features.rdd, mbb, opts, numBuckets:_*)

  @throws(classOf[IOException])
  override def run(opts: STOptions, inputs: Array[String], outputs: Array[String], sc: SparkContext): Unit = {
    // Extract user parameters
    val numBuckets = opts.getInt(NumBuckets, 1000)
    val features = sc.spatialFile(inputs(0), opts)

    val sizeFunction: IFeature => Int = opts.getString(HistogramValue, "count").toLowerCase match {
      case "count" => _ => 1
      case "size" => _.getStorageSize
      case "writesize" => new FeatureWriterSize(opts)
    }

    val method: HistogramOP.ComputationMethod = opts.getString(ComputationMethod, "twopasses").toLowerCase() match {
      case "twopasses" => HistogramOP.TwoPass
      case "onehalfpass" => HistogramOP.OneHalfPass
      case "onepass" => HistogramOP.OnePass
      case "sparse" => HistogramOP.Sparse
    }

    val htype: HistogramOP.HistogramType = opts.getString(HistogramType, "simple").toLowerCase match {
      case "simple" => HistogramOP.PointHistogram
      case "euler" => HistogramOP.EulerHistogram
    }
    val histogram = HistogramOP.computeHistogram(features, sizeFunction, method, htype, numBuckets)

    // Print the dataset's histogram to the output
    val outStream = new PrintStream(outputs(0))
    histogram.print(outStream, opts.getBoolean(IncludeZeros, false))
    outStream.close()
  }
}
