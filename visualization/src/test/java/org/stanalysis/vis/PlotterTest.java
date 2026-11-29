package org.stanalysis.vis;

import org.apache.spark.st_analysis.utils.JavaSparkTest;

public class PlotterTest extends JavaSparkTest {

  public void testGetExtension() {
    String expectedExtension = ".png";
    String actualExtension = Plotter.getImageExtension("gplot");
    assertEquals(expectedExtension, actualExtension);
  }

  public void testGetExtensionFromClass() {
    String expectedExtension = ".png";
    String actualExtension = Plotter.getImageExtension(GeometricPlotter.class);
    assertEquals(expectedExtension, actualExtension);
  }

}