
package org.apache.spark.st_analysis.utils

import org.stanalysis.STAnalysis
import org.apache.spark.sql.SparkSession

/**
 * A mixin for Scala tests that creates a Spark context and adds methods to create an empty scratch directory
 */
trait SpatialTest extends ScalaSparkTest {

  override def sparkSession: SparkSession = {
    val session = super.sparkSession
    STAnalysis.register(session)
    session
  }
}