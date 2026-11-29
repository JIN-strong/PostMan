
package org.stanalysis.core.spatialType;

import org.stanalysis.core.spatialType.GeometryHelper;
import org.stanalysis.core.spatialType.PointND;
import junit.framework.TestCase;
import org.locationtech.jts.geom.GeometryFactory;

public class GeometryHelperTest extends TestCase {

  public static GeometryFactory geometryFactory = new GeometryFactory();

  public void testRelate() {
    PointND p1 = new PointND(geometryFactory, 2, 0.0, 0.0);
    PointND p2 = new PointND(geometryFactory, 2, 2.0, 1.0);
    PointND p3 = new PointND(geometryFactory, 2, 4.0, 2.0);
    PointND p4 = new PointND(geometryFactory, 2, 2.0, 0.0);
    PointND p5 = new PointND(geometryFactory, 2, 0.0, 3.0);

    assertTrue(GeometryHelper.relate(p1.getCoordinate(0), p1.getCoordinate(1), p2.getCoordinate(0), p2.getCoordinate(1), p3.getCoordinate(0), p3.getCoordinate(1)) == 0);
    assertTrue(GeometryHelper.relate(p1.getCoordinate(0), p1.getCoordinate(1), p2.getCoordinate(0), p2.getCoordinate(1), p4.getCoordinate(0), p4.getCoordinate(1)) < 0);
    assertTrue(GeometryHelper.relate(p1.getCoordinate(0), p1.getCoordinate(1), p2.getCoordinate(0), p2.getCoordinate(1), p5.getCoordinate(0), p5.getCoordinate(1)) > 0);
  }

  public void testPointOnLineSegment() {
    PointND p1 = new PointND(geometryFactory, 2, 0.0, 0.0);
    PointND p2 = new PointND(geometryFactory, 2, 2.0, 1.0);
    PointND p3 = new PointND(geometryFactory, 2, 4.0,2.0);
    PointND p4 = new PointND(geometryFactory, 2, 2.0,0.0);
    PointND p5 = new PointND(geometryFactory, 2, 1.0,0.5);
    assertFalse(GeometryHelper.pointOnLineSegment(p1.getCoordinate(0), p1.getCoordinate(1), p2.getCoordinate(0), p2.getCoordinate(1), p3.getCoordinate(0), p3.getCoordinate(1)));
    assertFalse(GeometryHelper.pointOnLineSegment(p1.getCoordinate(0), p1.getCoordinate(1), p2.getCoordinate(0), p2.getCoordinate(1), p4.getCoordinate(0), p4.getCoordinate(1)));
    assertTrue( GeometryHelper.pointOnLineSegment(p1.getCoordinate(0), p1.getCoordinate(1), p2.getCoordinate(0), p2.getCoordinate(1), p5.getCoordinate(0), p5.getCoordinate(1)));
    assertTrue( GeometryHelper.pointOnLineSegment(p2.getCoordinate(0), p2.getCoordinate(1), p1.getCoordinate(0), p1.getCoordinate(1), p5.getCoordinate(0), p5.getCoordinate(1)));
  }

  public void testLineSegmentOverlap() {
    PointND p1 = new PointND(geometryFactory, 2, 0.0, 0.0);
    PointND p2 = new PointND(geometryFactory, 2, 2.0, 1.0);
    PointND p3 = new PointND(geometryFactory, 2, 2.0, 0.0);
    PointND p4 = new PointND(geometryFactory, 2, 0.0, 5.0);
    assertTrue(GeometryHelper.lineSegmentOverlap(p1.getCoordinate(0), p1.getCoordinate(1), p2.getCoordinate(0), p2.getCoordinate(1), p3.getCoordinate(0), p3.getCoordinate(1), p4.getCoordinate(0), p4.getCoordinate(1)));
    assertFalse(GeometryHelper.lineSegmentOverlap(p1.getCoordinate(0), p1.getCoordinate(1), p3.getCoordinate(0), p3.getCoordinate(1), p2.getCoordinate(0), p2.getCoordinate(1), p4.getCoordinate(0), p4.getCoordinate(1)));
  }

  public void testTriangleArea() {
    PointND p1 = new PointND(geometryFactory, 2, 0.0, 0.0);
    PointND p2 = new PointND(geometryFactory, 2, 2.0, 0.0);
    PointND p3 = new PointND(geometryFactory, 2, 0.0, 2.0);
    assertEquals(2.0, GeometryHelper.absTriangleArea(p1.getCoordinate(0), p1.getCoordinate(1), p2.getCoordinate(0), p2.getCoordinate(1), p3.getCoordinate(0), p3.getCoordinate(1)));
    assertEquals(2.0, GeometryHelper.signedTriangleArea(p1.getCoordinate(0), p1.getCoordinate(1), p2.getCoordinate(0), p2.getCoordinate(1), p3.getCoordinate(0), p3.getCoordinate(1)));
    assertEquals(-2.0, GeometryHelper.signedTriangleArea(p1.getCoordinate(0), p1.getCoordinate(1), p3.getCoordinate(0), p3.getCoordinate(1), p2.getCoordinate(0), p2.getCoordinate(1)));
  }
}