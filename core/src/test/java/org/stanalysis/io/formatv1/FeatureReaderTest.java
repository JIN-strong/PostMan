package org.stanalysis.io.formatv1;

import org.apache.spark.st_analysis.utils.JavaSpatialSparkTest;
import org.stanalysis.io.formatv1.function.FeatureReader;

public class FeatureReaderTest extends JavaSpatialSparkTest {

  public void testGetFileExtension() {
    String expectedExtension = ".geojson";
    String actualExtension = FeatureReader.getFileExtension("geojson");
    assertEquals(expectedExtension, actualExtension);
  }

}