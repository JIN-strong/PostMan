
package org.stanalysis.io.formatv1;

import org.stanalysis.cli.Cat;
import org.stanalysis.common.util.STOptions;
import org.stanalysis.io.formatv1.csv.CSVFeatureReader;
import org.stanalysis.io.formatv1.function.SpatialWriter;
import org.apache.hadoop.fs.Path;
import org.apache.spark.st_analysis.utils.JavaSpatialSparkTest;

import java.io.File;

public class CatTest extends JavaSpatialSparkTest {

  public void testConvertToRTree() {
    String input = new Path(scratchPath(), "test.input").toString();
    copyResource("/io/test111.points", new File(input));
    String output = new Path(scratchPath(), "test.rtree").toString();
    STOptions opts = new STOptions(false).set("iformat","point").set("oformat", "rtree");
    opts.set(CSVFeatureReader.FieldSeparator, ",");
    opts.set(SpatialWriter.OutputFormat(), "rtree");

    Cat.run(opts, new String[] {input}, new String[] {output}, sparkContext());
    assertFileExists(output);

    // Now convert it back to CSV to make sure it was written correctly
    String rtreeFile = output;
    output = new Path(scratchPath(), "converted_back.csv").toString();
    opts = new STOptions(false).set("iformat", "rtree").set("oformat", "point");
    opts.set(CSVFeatureReader.FieldSeparator, ",");
    opts.set(SpatialWriter.OutputFormat(), "point");
    Cat.run(opts, new String[] {rtreeFile}, new String[] {output}, sparkContext());
    assertFileExists(output);
    String[] lines = readFile(new File(new File(output), "part-00000.csv").getPath());
    assertEquals(111, lines.length);
  }
}