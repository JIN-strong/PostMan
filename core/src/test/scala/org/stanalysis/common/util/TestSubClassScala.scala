
package org.stanalysis.common.util

import org.stanalysis.cli.CLIOperation

import java.util
import org.apache.spark.SparkContext

@OperationMetadata(
  shortName = "subtest1",
  description = "..."
)
object TestSubClassScala extends CLIOperation {
  @OperationParam(description = "description", defaultValue = "false", required = true) val ScalaParam = "sparam2"

  override def addDependentClasses(opts: STOptions, classes: util.Stack[Class[_]]): Unit = {
    classes.push(TestBaseClassScala.getClass)
  }

  override def run(opts: STOptions, inputs: Array[String], outputs: Array[String], sc: SparkContext): Any = ???
}
