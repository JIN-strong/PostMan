
package org.stanalysis.common.util

import org.apache.spark.st_analysis.utils.ScalaSparkTest

import org.scalatest.FunSuite



class LRUCacheTest extends FunSuite with ScalaSparkTest {
  test("Sort by insertion") {
    val cache = new LRUCache[Int, Int](4)
    cache += ((1, 100))
    cache += ((2, 100))
    cache += ((3, 100))
    cache += ((4, 100))
    cache += ((5, 100))
    assert(!cache.contains(1))
  }

  test("Sort by access") {
    val cache = new LRUCache[Int, Int](4)
    cache += ((1, 100))
    cache += ((2, 100))
    cache += ((3, 100))
    cache += ((4, 100))
    cache.get(1)
    cache += ((5, 100))
    assert(cache.size == 4)
    assert(!cache.contains(2))
  }

  test("With evict code") {
    var evictedRecord: Int = 0
    val cache = new LRUCache[Int, Int](4, (evictedK, evictedV) => evictedRecord = evictedK)
    cache += ((1, 100))
    cache += ((2, 100))
    cache += ((3, 100))
    cache += ((4, 100))
    cache += ((5, 100))
    assert(cache.size == 4)
    assert(!cache.contains(1))
    assert(evictedRecord == 1)
  }
}
