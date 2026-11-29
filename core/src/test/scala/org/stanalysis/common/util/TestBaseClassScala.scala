
package org.stanalysis.common.util

import OperationUtilTestOperations.TestBaseClass
import org.stanalysis.cli.CLIOperation
import org.apache.spark.SparkContext

@OperationMetadata(
  shortName = "test",
  description = "...",
  inheritParams = Array(classOf[TestBaseClass])
)
object TestBaseClassScala extends CLIOperation {
  @OperationParam(description = "description", defaultValue = "false") val ScalaParam = "sparam"

  override def run(opts: STOptions, inputs: Array[String], outputs: Array[String], sc: SparkContext): Any = ???
}
