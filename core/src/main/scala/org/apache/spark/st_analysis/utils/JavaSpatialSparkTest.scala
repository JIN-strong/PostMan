
package org.apache.spark.st_analysis.utils

import junit.framework.TestCase
import org.apache.spark.api.java.JavaSparkContext

/**
 * Base class for JUnit tests that use Spark.
 */
abstract class JavaSpatialSparkTest extends TestCase with SpatialTest {
  override def setUp(): Unit = beforeEach()
  override def tearDown(): Unit = afterEach()

  def javaSparkContext: JavaSparkContext = new JavaSparkContext(sparkContext)
}
