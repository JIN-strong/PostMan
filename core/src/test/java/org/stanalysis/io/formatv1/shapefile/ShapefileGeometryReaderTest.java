
package org.stanalysis.io.formatv1.shapefile;

import org.stanalysis.common.util.STOptions;
import org.apache.spark.st_analysis.utils.JavaSpatialSparkTest;
import org.stanalysis.core.spatialType.GeometryHelper;
import org.stanalysis.core.spatialType.GeometryType;
import org.stanalysis.io.formatv1.function.SpatialFileRDD;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.locationtech.jts.geom.*;

import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class ShapefileGeometryReaderTest extends JavaSpatialSparkTest {

  public void testReadHeader() throws IOException {
    DataInputStream in = new DataInputStream(getClass().getResourceAsStream("/io/usa-major-cities/usa-major-cities.shp"));
    ShapefileHeader header = new ShapefileHeader();
    header.readFields(in);
    in.close();

    assertEquals(1000, header.version);
    assertEquals(3460 / 2, header.fileLength);
    assertEquals(1, header.shapeType);
    assertEquals(-157.8, header.xmin, 1E-1);
    assertEquals(-69.8, header.xmax, 1E-1);
  }

  public void testReadPoints() throws IOException {
    Path shapefilePath = new Path(scratchPath(), "temp.shp");
    copyResource("/io/usa-major-cities/usa-major-cities.shp", new File(shapefilePath.toString()));
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    try {
      reader.initialize(shapefilePath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        assertTrue(reader.getCurrentValue() instanceof Point);
        assertEquals(2, GeometryHelper.getCoordinateDimension(reader.getCurrentValue()));
        recordCount++;
      }
      assertEquals(120, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testReadFromZipFile() throws IOException {
    Path zipPath = new Path(scratchPath(), "temp.zip");
    copyResource("/io/usa-major-cities.zip", new File(zipPath.toString()));
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    try {
      reader.initialize(zipPath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        assertTrue(reader.getCurrentValue() instanceof Point);
        recordCount++;
      }
      assertEquals(120, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testReadSparseFiles() throws IOException {
    // This test reads a file that has gaps in the .shp file that can only be detected through the .shx file
    Path zipPath = new Path(scratchPath(), "temp.zip");
    copyResource("/io/sparselines.zip", new File(zipPath.toString()));
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    try {
      reader.initialize(zipPath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        assertTrue(reader.getCurrentValue() instanceof MultiLineString ||
            reader.getCurrentValue() instanceof LineString);
        recordCount++;
      }
      assertEquals(2, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testReadMultipoint() throws IOException {
    Path zipPath = new Path(scratchPath(), "temp.zip");
    copyResource("/io/multipoint.zip", new File(zipPath.toString()));
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    try {
      reader.initialize(zipPath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        assertEquals(GeometryType.MULTIPOINT.typename, reader.getCurrentValue().getGeometryType());
        recordCount++;
      }
      assertEquals(3, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testReadLineMZ() throws IOException {
    Path zipPath = new Path(scratchPath(), "temp.zip");
    copyResource("/io/polylinemz.zip", new File(zipPath.toString()));
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    try {
      reader.initialize(zipPath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        assertTrue(reader.getCurrentValue().getGeometryType().equalsIgnoreCase(GeometryType.MULTILINESTRING.typename) ||
            reader.getCurrentValue().getGeometryType().equalsIgnoreCase(GeometryType.LINESTRING.typename));
        recordCount++;
      }
      assertEquals(1, recordCount);
    } finally {
      reader.close();
    }
  }


  public void testReadLines() throws IOException {
    Path shapefilePath = new Path(scratchPath(), "temp.shp");
    copyResource("/io/usa-major-highways/usa-major-highways.shp", new File(shapefilePath.toString()));
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    try {
      reader.initialize(shapefilePath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        assertTrue(reader.getCurrentValue() instanceof MultiLineString || reader.getCurrentValue() instanceof LineString);
        recordCount++;
      }
      assertEquals(233, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testReadPolygons() throws IOException {
    Path shapefilePath = new Path(scratchPath(), "temp.zip");
    copyResource("/io/tl_2017_44_elsd.zip", new File(shapefilePath.toString()));
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    try {
      reader.initialize(shapefilePath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        assertTrue(reader.getCurrentValue().getGeometryType().equals(GeometryType.MultiPolygonName) ||
            reader.getCurrentValue().getGeometryType().equals(GeometryType.PolygonName));
        recordCount++;
      }
      assertEquals(5, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testReadPolygonsMZ() throws IOException {
    Path shapefilePath = new Path(scratchPath(), "temp.zip");
    copyResource("/io/polygonmz.zip", new File(shapefilePath.toString()));
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    try {
      reader.initialize(shapefilePath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        assertTrue(reader.getCurrentValue().getGeometryType().equals("MultiPolygon") ||
            reader.getCurrentValue().getGeometryType().equals("Polygon"));
        recordCount++;
      }
      assertEquals(1, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testFilter() throws IOException {
    Path shapefilePath = new Path(scratchPath(), "temp.shp");
    copyResource("/io/usa-major-cities/usa-major-cities.shp", new File(shapefilePath.toString()));
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    try {
      STOptions conf = new STOptions();
      conf.set(SpatialFileRDD.FilterMBR(), "-160,18,-140,64");
      reader.initialize(shapefilePath, conf);
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        recordCount++;
      }
      assertEquals(2, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testFilterPolygons() throws IOException {
    File shapefilePath = makeFileCopy("/io/tl_2017_44_elsd.zip");
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    try {
      STOptions conf = new STOptions();
      conf.set(SpatialFileRDD.FilterMBR(), "-71.449,41.416,-71.286,41.632");
      reader.initialize(new Path(shapefilePath.getPath()), conf);
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        recordCount++;
      }
      assertEquals(1, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testReadPolygonsWithHoles() throws IOException {
    Path shapefilePath = new Path(scratchPath(), "temp.zip");
    copyResource("/io/simpleshape.zip", new File(shapefilePath.toString()));
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    try {
      reader.initialize(shapefilePath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        assertTrue(reader.getCurrentValue().getGeometryType().equals(GeometryType.MultiPolygonName) ||
            reader.getCurrentValue().getGeometryType().equals(GeometryType.PolygonName));
        recordCount++;
      }
      assertEquals(2, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testBadPolygon() throws IOException {
    // Test a polygon that does not have the starting and ending points matching
    Path shapefilePath = new Path(scratchPath(), "temp.zip");
    copyResource("/io/badpolygon.zip", new File(shapefilePath.toString()));
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    try {
      reader.initialize(shapefilePath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        assertTrue(reader.getCurrentValue().getGeometryType().equals(GeometryType.MULTIPOLYGON.typename) ||
            reader.getCurrentValue().getGeometryType().equals(GeometryType.POLYGON.typename));
        recordCount++;
      }
      assertEquals(1, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testReadLinesWithM() throws IOException {
    Path shapefilePath = new Path(scratchPath(), "linetest.zip");
    copyResource("/io/linetest.zip", new File(shapefilePath.toString()));
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    try {
      reader.initialize(shapefilePath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        Geometry geom = reader.getCurrentValue();
        assertTrue(geom.getGeometryType().equals(GeometryType.MultiLineStringName) ||
            geom.getGeometryType().equals(GeometryType.LineStringName));
        recordCount++;
        LineString l = (LineString) geom;
        assertEquals(4, l.getNumPoints());
        assertEquals(1.1, l.getCoordinateN(0).getM());
        assertEquals(2.2, l.getCoordinateN(1).getM());
        assertEquals(3.3, l.getCoordinateN(2).getM());
        assertEquals(4.4, l.getCoordinateN(3).getM());
      }
      assertEquals(1, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testReadMutableObjects() throws IOException {
    Path shapefilePath = new Path(scratchPath(), "temp.shp");
    copyResource("/io/usa-major-cities/usa-major-cities.shp", new File(shapefilePath.toString()));
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    List<Geometry> geometries = new ArrayList<>();
    try {
      reader.initialize(shapefilePath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        geometries.add(reader.getCurrentValue());
        assertTrue(reader.getCurrentValue() instanceof Point);
        recordCount++;
      }
      assertEquals(120, recordCount);
    } finally {
      reader.close();
    }
  }
  public void testReadImmutableObjects() throws IOException {
    Path shapefilePath = new Path(scratchPath(), "temp.shp");
    Path indexfilePath = new Path(scratchPath(), "temp.shx");
    copyResource("/io/usa-major-cities/usa-major-cities.shp", new File(shapefilePath.toString()));
    copyResource("/io/usa-major-cities/usa-major-cities.shx", new File(indexfilePath.toString()));
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    List<Geometry> geometries = new ArrayList<>();
    try {
      reader.initialize(shapefilePath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        geometries.add(reader.getCurrentValue());
        assertTrue(reader.getCurrentValue() instanceof Point);
        recordCount++;
      }
      assertEquals(120, recordCount);
      assertNotSame(geometries.get(0), geometries.get(1));
    } finally {
      reader.close();
    }
  }

  public void testReadFileWithEmptyGeometries() throws IOException {
    Path shapefilePath = new Path(scratchPath(), "temp.zip");
    copyResource("/io/test_empty.zip", new File(shapefilePath.toString()));
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    try {
      reader.initialize(shapefilePath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        if (reader.iShape == 2)
          assertTrue(reader.getCurrentValue().isEmpty());
        else
          assertTrue(reader.getCurrentValue() instanceof Point);
        recordCount++;
      }
      assertEquals(2, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testSkipEmptyGeometriesWhenFiltering() throws IOException {
    Path shapefilePath = new Path(scratchPath(), "temp.zip");
    copyResource("/io/test_empty.zip", new File(shapefilePath.toString()));
    ShapefileGeometryReader reader = new ShapefileGeometryReader();
    try {
      STOptions conf = new STOptions();
      conf.set(SpatialFileRDD.FilterMBR(), "0,0,10,10");
      reader.initialize(shapefilePath, conf);
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        assertTrue(reader.getCurrentValue() instanceof Point);
        recordCount++;
      }
      assertEquals(1, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testReadEmptyGeometries() throws IOException {
    GeometryFactory factory = new GeometryFactory();
    Geometry[] geometries = {
        factory.createPoint(),
        factory.createLineString(),
        factory.createPolygon(),
        factory.createMultiLineString(),
        factory.createMultiPolygon(),
        factory.createMultiPoint(),
    };
    for (Geometry expected : geometries) {
      File shpfile = new File(scratchDir(), "file.shp");
      ShapefileGeometryWriter writer = new ShapefileGeometryWriter();
      writer.initialize(new Path(shpfile.getPath()), new Configuration());
      writer.write(expected);
      writer.close();

      // Read it back
      ShapefileGeometryReader reader = new ShapefileGeometryReader();
      reader.initialize(new Path(shpfile.getPath()), new STOptions());
      assertTrue("Must have one record", reader.nextKeyValue());
      Geometry actual = reader.getCurrentValue();
      assertTrue("Geometry should be empty "+actual, actual.isEmpty());
      assertFalse(reader.nextKeyValue());
      reader.close();
    }
  }

}