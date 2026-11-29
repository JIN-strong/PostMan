
package org.stanalysis.cli

import org.stanalysis.common.util.STOptions
import org.apache.spark.SparkContext
import org.apache.spark.api.java.JavaSparkContext

import java.io.IOException

trait JCLIOperation extends CLIOperation {

  override def run(opts: STOptions, inputs: Array[String], outputs: Array[String], sc: SparkContext): Any =
    run(opts, inputs, outputs, JavaSparkContext.fromSparkContext(sc))

  @throws(classOf[IOException])
  def run(opts: STOptions, inputs: Array[String], outputs: Array[String], sc: JavaSparkContext): Any
}
