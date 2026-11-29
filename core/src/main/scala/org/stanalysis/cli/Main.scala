
package org.stanalysis.cli

import org.stanalysis.common.util.OperationHelper.{ParsedCommandLineOptions, printOperationUsage}
import org.stanalysis.common.util.{OperationHelper, STOptions}
import org.stanalysis.STAnalysis
import org.apache.spark.SparkConf
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.st_analysis.CRSServer

/**
  * A main class that runs all supported operations from the command line
  */
object Main extends Logging {

  def main(args: Array[String]): Unit = {
    // Get the operation to run
    if (args.length == 0) {
      OperationHelper.printUsage(System.err)
      throw new RuntimeException("No arguments")
    }

    val parsedCLO: ParsedCommandLineOptions = OperationHelper.parseCommandLineArguments(args: _*)
    if (parsedCLO == null) {
      OperationHelper.printUsage(System.err)
      throw new RuntimeException("No command chosen")
    }

    // Check if the parameters are invalid
    if (!OperationHelper.checkOptions(parsedCLO, System.err)) {
      printOperationUsage(parsedCLO.operation, parsedCLO.options, System.err)
      throw new RuntimeException("Invalid parameters")
    }

    // Create the Spark context
    val conf = new SparkConf
    conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    conf.setAppName("STanalysis/" + parsedCLO.operation.metadata.shortName)

    // Set Spark master to local if not already set
    if (!conf.contains("spark.master"))
      conf.setMaster("local[*]")
    logInfo(s"Using master '${conf.get("spark.master")}'")

    val opInstance: CLIOperation =
      try {
        // 1- Test the operation as a Scala operation
        // See: https://stackoverflow.com/questions/1913092/getting-object-instance-by-string-name-in-scala
        val opClass = Class.forName(parsedCLO.operation.klass.getName)
        opClass.getField("MODULE$").get(opClass).asInstanceOf[CLIOperation]
      } catch {
        // 2- Fall back to Java operation
        case _: Exception => parsedCLO.operation.klass.asSubclass(classOf[CLIOperation]).newInstance
      }

    var sparkSession: SparkSession = null
    var t1: Long = System.nanoTime()
    try {
      sparkSession = SparkSession.builder().config(conf).getOrCreate()
      STAnalysis.register(sparkSession)
      val sparkContext = sparkSession.sparkContext
      // Close the CRSServer on application exit
      // Start the CRSServer and store the information in SparkConf
      CRSServer.startServer(sparkContext)
      t1 = System.nanoTime

      val opts: STOptions = parsedCLO.options
      opInstance.setup(opts)
      opInstance.run(opts, parsedCLO.inputs, parsedCLO.outputs, sparkContext)
      val t2 = System.nanoTime
      logInfo(f"The operation ${parsedCLO.operation.metadata.shortName} finished in ${(t2 - t1) * 1E-9}%f seconds")
    } catch {
      case _other: Exception =>
        val t2 = System.nanoTime
        logError(f"The operation ${parsedCLO.operation.metadata.shortName} failed after ${(t2 - t1) * 1E-9}%f seconds")
        throw _other
    } finally {
      if (sparkSession != null) sparkSession.stop()
    }
  }
}
