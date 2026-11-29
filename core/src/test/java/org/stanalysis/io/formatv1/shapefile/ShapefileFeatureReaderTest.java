
package org.stanalysis.io.formatv1.shapefile;

import org.stanalysis.common.util.STOptions;
import org.apache.spark.st_analysis.utils.JavaSpatialSparkTest;
import org.stanalysis.core.spatialType.IFeature;
import org.stanalysis.io.formatv1.function.SpatialFileRDD;
import org.apache.hadoop.fs.Path;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class ShapefileFeatureReaderTest extends JavaSpatialSparkTest {

  public void testReadFile() throws IOException {
    // Copy the required files
    String dbfFile = "/io/usa-major-cities/usa-major-cities.dbf";
    Path dbfPath = new Path(scratchPath(), "temp.dbf");
    copyResource(dbfFile, new File(dbfPath.toString()));
    String shpFile = "/io/usa-major-cities/usa-major-cities.shp";
    Path shpPath = new Path(scratchPath(), "temp.shp");
    copyResource(shpFile, new File(shpPath.toString()));

    ShapefileFeatureReader reader = new ShapefileFeatureReader();
    try {
      reader.initialize(shpPath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        IFeature f = reader.getCurrentValue();
        assertNotNull(f.get(1));
        recordCount++;
      }
      assertEquals(120, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testReadNonCompressedShapeFileWithEmptyTrail() throws IOException {
    // Copy the required files
    File inputPath = makeResourceCopy("/io/linetest");
    Path shpPath = new Path(inputPath.getPath(), "linetest.shp");

    ShapefileFeatureReader reader = new ShapefileFeatureReader();
    try {
      reader.initialize(shpPath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        IFeature f = reader.getCurrentValue();
        assertNotNull(f.get(1));
        recordCount++;
      }
      assertEquals(1, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testReadCompressedSparseFile() throws IOException {
    // Copy the required file
    String zipFile = "/io/sparselines.zip";
    Path zipPath = new Path(scratchPath(), "temp.zip");
    copyResource(zipFile, new File(zipPath.toString()));

    ShapefileFeatureReader reader = new ShapefileFeatureReader();
    try {
      reader.initialize(zipPath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        IFeature f = reader.getCurrentValue();
        assertNotNull(f.get(1));
        recordCount++;
      }
      assertEquals(2, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testReadCompressedFileWithUpperCaseExtension() throws IOException {
    // Copy the required file
    File input = makeResourceCopy("/io/linetest2.zip");

    ShapefileFeatureReader reader = new ShapefileFeatureReader();
    try {
      reader.initialize(new Path(input.getPath()), new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        IFeature f = reader.getCurrentValue();
        assertNotNull(f.get(1));
        recordCount++;
      }
      assertEquals(1, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testIterableInterface() throws IOException {
    // Copy the required files
    String dbfFile = "/io/usa-major-cities/usa-major-cities.dbf";
    Path dbfPath = new Path(scratchPath(), "temp.dbf");
    copyResource(dbfFile, new File(dbfPath.toString()));
    String shpFile = "/io/usa-major-cities/usa-major-cities.shp";
    Path shpPath = new Path(scratchPath(), "temp.shp");
    copyResource(shpFile, new File(shpPath.toString()));

    ShapefileFeatureReader reader = new ShapefileFeatureReader();
    try {
      reader.initialize(shpPath, new STOptions());
      int recordCount = 0;
      for (IFeature f : reader) {
        assertNotNull(f);
        recordCount++;
      }
      assertEquals(120, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testReadCompressedZipFile() throws IOException {
    // Copy the required file
    String zipFile = "/io/usa-major-cities.zip";
    Path zipPath = new Path(scratchPath(), "temp.zip");
    copyResource(zipFile, new File(zipPath.toString()));

    ShapefileFeatureReader reader = new ShapefileFeatureReader();
    try {
      reader.initialize(zipPath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        IFeature f = reader.getCurrentValue();
        assertNotNull(f.get(1));
        recordCount++;
      }
      assertEquals(120, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testReadCompressedZipFileWithMultipleShapefiles() throws IOException {
    // Copy the required file
    String zipFile = "/io/points.zip";
    Path zipPath = new Path(scratchPath(), "points.zip");
    copyResource(zipFile, new File(zipPath.toString()));

    ShapefileFeatureReader reader = new ShapefileFeatureReader();
    try {
      reader.initialize(zipPath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        IFeature f = reader.getCurrentValue();
        assertNotNull(f.get(1));
        recordCount++;
      }
      assertEquals(6, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testFilter() throws IOException {
    // Copy the required files
    String dbfFile = "/io/usa-major-cities/usa-major-cities.dbf";
    Path dbfPath = new Path(scratchPath(), "temp.dbf");
    copyResource(dbfFile, new File(dbfPath.toString()));
    String shpFile = "/io/usa-major-cities/usa-major-cities.shp";
    Path shpPath = new Path(scratchPath(), "temp.shp");
    copyResource(shpFile, new File(shpPath.toString()));

    ShapefileFeatureReader reader = new ShapefileFeatureReader();
    try {
      STOptions conf = new STOptions();
      conf.set(SpatialFileRDD.FilterMBR(), "-160,18,-140,64");
      reader.initialize(shpPath, conf);
      int recordCount = 0;
      ArrayList<String> names = new ArrayList<>();
      names.add("Anchorage");
      names.add("Honolulu");
      while (reader.nextKeyValue()) {
        IFeature f = reader.getCurrentValue();
        String name = f.getAs("NAME");
        assertTrue("Unexpected result " + name, names.remove(name));
        recordCount++;
      }
      assertTrue(names.isEmpty());
      assertEquals(2, recordCount);
    } finally {
      reader.close();
    }
  }

  public void testReadImmutableFile() throws IOException {
    // Copy the required files
    String dbfFile = "/io/usa-major-cities/usa-major-cities.dbf";
    Path dbfPath = new Path(scratchPath(), "temp.dbf");
    copyResource(dbfFile, new File(dbfPath.toString()));
    String shpFile = "/io/usa-major-cities/usa-major-cities.shp";
    Path shpPath = new Path(scratchPath(), "temp.shp");
    copyResource(shpFile, new File(shpPath.toString()));
    List<IFeature> features = new ArrayList<>();

    ShapefileFeatureReader reader = new ShapefileFeatureReader();
    try {
      reader.initialize(shpPath, new STOptions());
      int recordCount = 0;
      while (reader.nextKeyValue()) {
        IFeature f = reader.getCurrentValue();
        features.add(f);
        assertNotNull(f.get(1));
        recordCount++;
      }
      assertEquals(120, recordCount);
    } finally {
      reader.close();
    }
  }
}