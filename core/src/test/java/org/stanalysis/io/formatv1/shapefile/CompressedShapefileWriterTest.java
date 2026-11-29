
package org.stanalysis.io.formatv1.shapefile;

import org.apache.spark.st_analysis.utils.JavaSpatialSparkTest;
import org.stanalysis.common.util.FileUtil;
import org.stanalysis.core.spatialType.Feature;
import org.stanalysis.core.spatialType.GeometryReader;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.locationtech.jts.geom.CoordinateXY;
import org.locationtech.jts.geom.GeometryFactory;

import java.io.IOException;
import java.util.Enumeration;
import java.util.Random;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

public class CompressedShapefileWriterTest extends JavaSpatialSparkTest {

  public void testCreationWithOnePart() throws IOException, InterruptedException {
    GeometryFactory factory = GeometryReader.DefaultGeometryFactory;
    int numEntries = 100;
    Feature[] features = new Feature[numEntries];
    Random random = new Random(0);
    for (int i = 0; i < numEntries; i++)
      features[i] = Feature.create(null, factory.createPoint(new CoordinateXY(random.nextFloat(), random.nextFloat())));

    Configuration conf = sparkContext().hadoopConfiguration();
    Path outPath = new Path(scratchPath(), "test.zip");

    CompressedShapefileWriter writer = new CompressedShapefileWriter();
    try {
      writer.initialize(outPath, conf);
      for (Feature f : features)
        writer.write(f);
    } finally {
      writer.close();
    }

    FileSystem fileSystem = outPath.getFileSystem(conf);
    assertTrue("Shapefile not found", fileSystem.exists(outPath));
    // Open it as a ZIP file and ensure that it has one .shp file
    try (ZipFile zipFile = new ZipFile(outPath.toString())) {
      ZipEntry shpEntry = zipFile.getEntry("test.shp");
      assertNotNull(".shp entry not found", shpEntry);
    }
  }

  public void testCreationWithMultipleParts() throws IOException, InterruptedException {
    GeometryFactory factory = GeometryReader.DefaultGeometryFactory;
    int numEntries = 1000;
    Feature[] features = new Feature[numEntries];
    Random random = new Random(0);
    for (int i = 0; i < numEntries; i++)
      features[i] = Feature.create(null, factory.createPoint(new CoordinateXY(random.nextFloat(), random.nextFloat())));

    Configuration conf = sparkContext().hadoopConfiguration();
    conf.setLong(CompressedShapefileWriter.PartSize, 1000);
    Path outPath = new Path(scratchPath(), "test.zip");

    CompressedShapefileWriter writer = new CompressedShapefileWriter();
    try {
      writer.initialize(outPath, conf);
      for (Feature f : features)
        writer.write(f);
    } finally {
      writer.close();
    }

    FileSystem fileSystem = outPath.getFileSystem(conf);
    assertTrue("Shapefile not found", fileSystem.exists(outPath));
    // Open it as a ZIP file and ensure that it has multiple .shp files
    int shpCount = 0;
    try (ZipFile zipFile = new ZipFile(outPath.toString())) {
      Enumeration<? extends ZipEntry> entries = zipFile.entries();
      while (entries.hasMoreElements()) {
        ZipEntry entry = entries.nextElement();
        if (FileUtil.extensionMatches(entry.getName(), ".shp"))
          shpCount++;
      }
    }
    assertTrue("The input file should contain more than one shapefile", shpCount > 1);
  }
}