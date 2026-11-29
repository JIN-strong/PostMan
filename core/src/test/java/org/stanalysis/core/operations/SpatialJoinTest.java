
package org.stanalysis.core.operations;

import org.stanalysis.cli.SpatialJoin;
import org.stanalysis.common.util.STOptions;
import org.stanalysis.io.formatv1.function.SpatialWriter;
import org.apache.spark.st_analysis.utils.JavaSparkTest;

import java.io.File;
import java.io.IOException;

public class SpatialJoinTest extends JavaSparkTest {
  public void testSimpleSpatialJoin() throws IOException {
    File inputFile1 = new File(scratchDir(), "in.rect");
    File inputFile2 = new File(scratchDir(), "in.point");
    File outputFile = new File(scratchDir(), "out");
    copyResource("/spark/test.rect", inputFile1);
    copyResource("/spark/test2.points", inputFile2);

    STOptions opts = new STOptions(false)
        .set("iformat[0]", "envelope")
        .set("iformat[1]", "point(1,2)")
        .set("separator", ",")
        .set("skipheader[1]", true)
        .set("SpatialJoin.predicate", "contains");
    opts.set(SpatialWriter.OutputFormat(), "wkt");
    SpatialJoin.run(opts, new String[] {inputFile1.getPath(), inputFile2.getPath()},
        new String[] {outputFile.getPath()}, sparkContext());

    assertFileExists(outputFile.getPath());
    String[] lines = readFilesInDirAsLines(outputFile);
    assertEquals(2, lines.length);
  }

  public void testSpatialJoinMoreGeometries() throws IOException {
    File inputFile1 = new File(scratchDir(), "in1");
    File inputFile2 = new File(scratchDir(), "in2");
    File outputFile = new File(scratchDir(), "out");
    copyResource("/spark/sjoinr.wkt", inputFile1);
    copyResource("/spark/sjoins.wkt", inputFile2);

    STOptions opts = new STOptions(false)
        .set("iformat", "wkt")
        .set("SpatialJoin.predicate", "intersects");
    opts.set(SpatialWriter.OutputFormat(), "wkt");
    SpatialJoin.run(opts,new String[] {inputFile1.getPath(), inputFile2.getPath()},
        new String[] {outputFile.getPath()},  sparkContext());

    assertFileExists(outputFile.getPath());
    String[] lines = readFilesInDirAsLines(outputFile);
    assertEquals(5, lines.length);
  }

  public void testSpatialJoinPBSM() throws IOException {
    File inputFile1 = new File(scratchDir(), "in1");
    File inputFile2 = new File(scratchDir(), "in2");
    File outputFile = new File(scratchDir(), "out");
    copyResource("/spark/sjoinr.wkt", inputFile1);
    copyResource("/spark/sjoins.wkt", inputFile2);

    STOptions opts = new STOptions(false)
        .set("iformat", "wkt")
        .set("SpatialJoin.predicate", "intersects")
        .set("SpatialJoin.method", "pbsm");
    opts.set(SpatialWriter.OutputFormat(), "wkt");
    SpatialJoin.run(opts,new String[] {inputFile1.getPath(), inputFile2.getPath()},
        new String[] {outputFile.getPath()},  sparkContext());

    assertFileExists(outputFile.getPath());
    String[] lines = readFilesInDirAsLines(outputFile);
    assertEquals(5, lines.length);
  }

  public void testSpatialJoinMoreGeometriesContains() throws IOException {
    File inputFile1 = new File(scratchDir(), "in1");
    File inputFile2 = new File(scratchDir(), "in2");
    File outputFile = new File(scratchDir(), "out");
    copyResource("/spark/sjoinr.wkt", inputFile1);
    copyResource("/spark/sjoins.wkt", inputFile2);

    STOptions opts = new STOptions(false)
        .set("iformat", "wkt")
        .set("SpatialJoin.predicate", "contains");
    opts.set(SpatialWriter.OutputFormat(), "wkt");
    SpatialJoin.run(opts,new String[] {inputFile2.getPath(), inputFile1.getPath()},
        new String[] {outputFile.getPath()},  sparkContext());

    assertFileExists(outputFile.getPath());
    String[] lines = readFilesInDirAsLines(outputFile);
    assertEquals(2, lines.length);
  }

  public void testBNLJDuplicateAvoidance() throws IOException {
    File inputFile1 = new File(scratchDir(), "in1");
    File inputFile2 = new File(scratchDir(), "in2");
    File outputFile = new File(scratchDir(), "out");
    makeResourceCopy("/spark/sjoinr.grid", inputFile1);
    makeResourceCopy("/spark/sjoins.grid", inputFile2);

    STOptions opts = new STOptions(false)
        .set("iformat", "wkt")
        .set("SpatialJoin.predicate", "intersects")
        .set("SpatialJoin.method", "bnlj");
    opts.set(SpatialWriter.OutputFormat(), "wkt");
    SpatialJoin.run(opts,new String[] {inputFile1.getPath(), inputFile2.getPath()},
        new String[] {outputFile.getPath()},  sparkContext());

    assertFileExists(outputFile.getPath());
    String[] lines = readFilesInDirAsLines(outputFile);
    assertEquals(5, lines.length);
  }

  public void testDistributedJoin() throws IOException {
    File inputFile1 = new File(scratchDir(), "in.rect");
    File inputFile2 = new File(scratchDir(), "in.point");
    File outputFile = new File(scratchDir(), "out");
    copyResource("/spark/test.rect", inputFile1);
    copyResource("/spark/test2.points", inputFile2);

    STOptions opts = new STOptions(false)
        .set("iformat[0]", "envelope")
        .set("iformat[1]", "point(1,2)")
        .set("separator", ",")
        .set("skipheader[1]", true)
        .set("SpatialJoin.predicate", "contains")
        .set("SpatialJoin.method", "dj");
    opts.set(SpatialWriter.OutputFormat(), "wkt");
    SpatialJoin.run(opts,new String[] {inputFile1.getPath(), inputFile2.getPath()},
        new String[] {outputFile.getPath()},  sparkContext());

    assertFileExists(outputFile.getPath());
    String[] lines = readFilesInDirAsLines(outputFile);
    assertEquals(2, lines.length);
  }

  public void testDistributedJoinDuplicateAvoidance() throws IOException {
    File inputFile1 = new File(scratchDir(), "in1");
    File inputFile2 = new File(scratchDir(), "in2");
    File outputFile = new File(scratchDir(), "out");
    makeResourceCopy("/spark/sjoinr.grid", inputFile1);
    makeResourceCopy("/spark/sjoins.grid", inputFile2);

    STOptions opts = new STOptions(false)
        .set("iformat", "wkt")
        .set("SpatialJoin.predicate", "intersects")
        .set("SpatialJoin.method", "dj");
    opts.set(SpatialWriter.OutputFormat(), "wkt");
    SpatialJoin.run(opts,new String[] {inputFile1.getPath(), inputFile2.getPath()},
        new String[] {outputFile.getPath()},  sparkContext());

    assertFileExists(outputFile.getPath());
    String[] lines = readFilesInDirAsLines(outputFile);
    assertEquals(5, lines.length);
  }
}