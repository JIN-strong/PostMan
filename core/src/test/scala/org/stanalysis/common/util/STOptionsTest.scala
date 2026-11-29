
package org.stanalysis.common.util

import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.scalatest.FunSuite



class STOptionsTest extends FunSuite with ScalaSparkTest {
  test("retain index") {
    val opts = new STOptions().set("key1[1]", "val1")
      .set("key1[2]", "val2")
      .set("key3", "val3")
      .set("key4[2]", "val4")
    assert(opts("key1[1]") == "val1")
    val opts1 = opts.retainIndex(1)
    assert(opts1("key1") == "val1")
    assert(!opts1.contains("key4"))
    assert(opts1("key3") == "val3")
    val opts2 = opts.retainIndex(2)
    assert(opts2("key1") == "val2")
    assert(opts2("key3") == "val3")
    assert(opts2("key4") == "val4")
  }

  test("Load defaults") {
    val opts = new STOptions(false)
    assert(opts.isEmpty)

    val opts2 = new STOptions()
    assert(opts2.nonEmpty)
  }

  test("Convert from a map") {
    def opts: STOptions = Map("key1" -> "value1", "key2" -> "value2")
    assert(opts("key1") == "value1")
    assert(opts("key2") == "value2")
  }
}
