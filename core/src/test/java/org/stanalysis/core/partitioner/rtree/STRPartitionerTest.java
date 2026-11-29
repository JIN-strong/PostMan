
package org.stanalysis.core.partitioner.rtree;

import org.stanalysis.common.util.STOptions;
import org.apache.spark.st_analysis.utils.JavaSpatialSparkTest;
import org.stanalysis.common.util.IntArray;
import org.stanalysis.core.spatialType.EnvelopeND;
import org.stanalysis.core.spatialType.EnvelopeNDLite;
import org.stanalysis.core.spatialType.PointND;
import org.stanalysis.core.statistics.Summary;
import org.locationtech.jts.geom.GeometryFactory;

import java.io.IOException;

public class STRPartitionerTest extends JavaSpatialSparkTest {

  public void testPartition2DPoints() throws IOException {
    double[][] coords = readCoordsResource("/io/test.points");
    STRPartitioner partitioner = new STRPartitioner();
    partitioner.setup(new STOptions(false), true);
    Summary summary = new Summary();
    summary.set(new double[] {1.0, 0.0}, new double[] {12.0, 12.0});
    summary.setNumFeatures(11);
    summary.setSize(11 * 2 * 8);
    partitioner.construct(summary, coords, null, 4);
    assertEquals(3, partitioner.splitCoords.length);
    assertEquals(5.5, partitioner.splitCoords[0]);
    assertEquals(8.0, partitioner.splitCoords[1]);
    assertEquals(7.0, partitioner.splitCoords[2]);

    // Test overlap a single partition
    EnvelopeND env = new EnvelopeND(new GeometryFactory(), 2, 0.0, 0.0, 0.0, 0.0);
    assertEquals(0, partitioner.overlapPartition(env));
    env.set(new double[] {0.0, 10.0}, new double[] {0.0, 10.0});
    assertEquals(1, partitioner.overlapPartition(env));
    env.set(new double[] {10.0, 0.0}, new double[] {10.0, 0.0});
    assertEquals(2, partitioner.overlapPartition(env));
    env.set(new double[] {10.0, 10.0}, new double[] {10.0, 10.0});
    assertEquals(3, partitioner.overlapPartition(env));

    // Test overlap multiple partitions
    env.set(new double[] {0.0, 0.0}, new double[] {1.0, 10.0});
    IntArray partitions = new IntArray();
    partitioner.overlapPartitions(env, partitions);
    assertEquals(2, partitions.size());
    assertTrue(partitions.contains(0));
    assertTrue(partitions.contains(1));

    // Test partition MBR
    EnvelopeNDLite mbb = new EnvelopeNDLite(2);
    partitioner.getPartitionMBR(0, mbb);
    assertEquals(new EnvelopeNDLite(2, Double.NEGATIVE_INFINITY, Double.NEGATIVE_INFINITY, 5.5, 8.0), mbb);
    partitioner.getPartitionMBR(1, mbb);
    assertEquals(new EnvelopeNDLite(2, Double.NEGATIVE_INFINITY, 8.0, 5.5, Double.POSITIVE_INFINITY), mbb);
    partitioner.getPartitionMBR(2, mbb);
    assertEquals(new EnvelopeNDLite(2, 5.5, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, 7.0), mbb);
    partitioner.getPartitionMBR(3, mbb);
    assertEquals(new EnvelopeNDLite(2, 5.5, 7.0, Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY), mbb);
  }

  public void testGetPartitionCount() throws IOException {
    double[][] coords = readCoordsResource("/io/test111.points");
    int numDimensions = coords.length;
    int numPoints = coords[0].length;
    STRPartitioner partitioner = new STRPartitioner();
    partitioner.setup(new STOptions(false), true);
    Summary summary = new Summary();
    summary.setCoordinateDimension(numDimensions);
    PointND p = new PointND(new GeometryFactory(), numDimensions);
    for (int $i = 0; $i < numPoints; $i++) {
      for (int $d = 0; $d < numDimensions; $d++) {
        p.setCoordinate($d, coords[$d][$i]);
      }
      summary.expandToGeometry(p);
    }
    summary.setNumFeatures(numPoints);
    summary.setSize(numPoints * numDimensions * 8);
    partitioner.construct(summary, coords, null, 25);
    assertEquals(25, partitioner.numPartitions());
  }
}