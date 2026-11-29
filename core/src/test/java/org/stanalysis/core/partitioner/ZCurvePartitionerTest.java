
package org.stanalysis.core.partitioner;

import org.stanalysis.common.util.STOptions;
import org.apache.spark.st_analysis.utils.JavaSpatialSparkTest;
import org.stanalysis.core.spatialType.EnvelopeND;
import org.stanalysis.core.statistics.Summary;
import org.locationtech.jts.geom.GeometryFactory;

public class ZCurvePartitionerTest extends JavaSpatialSparkTest {

  public void testPartition2DPoints() {
    double[][] coords = readCoordsResource("/io/test.points");
    ZCurvePartitioner partitioner = new ZCurvePartitioner();
    partitioner.setup(new STOptions(false), false);
    Summary summary = new Summary();
    summary.set(new double[]{1.0, 0.0}, new double[]{12.0, 12.0});
    summary.setNumFeatures(11);
    summary.setSize(11 * 2 * 8);
    partitioner.construct(summary, coords, null, 3);

    // Test the split coordinates
    assertEquals(3, partitioner.splitPoints[0].length);
    assertEquals(3.0, partitioner.splitPoints[0][0]);
    assertEquals(8.0, partitioner.splitPoints[1][0]);
    assertEquals(12.0, partitioner.splitPoints[0][1]);
    assertEquals(2.0, partitioner.splitPoints[1][1]);

    // Test overlap partition
    EnvelopeND env = new EnvelopeND(new GeometryFactory(), 2);
    env.set(new double[] {3.0, 5.0}, new double[]{3.0, 5.0});
    assertEquals(0, partitioner.overlapPartition(env));
    env.set(new double[] {4.0, 9.0}, new double[]{4.0, 9.0});
    assertEquals(1, partitioner.overlapPartition(env));
    env.set(new double[] {9.0, 8.0}, new double[]{9.0, 8.0});
    assertEquals(2, partitioner.overlapPartition(env));
  }
}