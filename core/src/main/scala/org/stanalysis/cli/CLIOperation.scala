
package org.stanalysis.cli

import org.stanalysis.common.util.{IConfigurable, STOptions}
import org.apache.spark.SparkContext

import java.io.{IOException, PrintStream};

/**
  * An interface for a command-line operation that runs from Scala
  */
trait CLIOperation extends IConfigurable {

  /**
   * Run the main function using the given user command-line options and spark context
   *
   * @param opts user options for configuring the operation
   * @param inputs inputs provided by the user
   * @param outputs outputs provided by the user
   * @param sc the Spark context used to run the operation
   * @return an optional result of this operation
   */
  @throws(classOf[IOException])
  def run(opts: STOptions, inputs: Array[String], outputs: Array[String], sc: SparkContext): Any

  /**
   * Print the usage of this class (if any)
   * @param out
   */
  def printUsage(out: PrintStream): Unit = {}
}
