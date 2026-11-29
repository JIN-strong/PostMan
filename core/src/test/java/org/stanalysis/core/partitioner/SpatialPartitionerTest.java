
package org.stanalysis.core.partitioner;

import org.stanalysis.core.statistics.Summary;
import org.apache.spark.st_analysis.utils.JavaSpatialSparkTest;

public class SpatialPartitionerTest extends JavaSpatialSparkTest {

  public void testComputeNumberOfPartitions() {
    Summary s = new Summary();
    s.set(new double[]{-1.0, -2.0}, new double[] {2.0, 4.0});
    s.setSize(10L * 1024 * 1024 * 1024); // 10 GB
    s.setNumFeatures(10000000); // 10M records ~> 1 KB / record
    assertEquals(10, IndexHelper.computeNumberOfPartitions(
        "fixed", 10, s));
    assertEquals(80, IndexHelper.computeNumberOfPartitions(
        "size", 128L*1024*1024, s));
    assertEquals(100, IndexHelper.computeNumberOfPartitions(
        "count", 100000, s));
  }

}