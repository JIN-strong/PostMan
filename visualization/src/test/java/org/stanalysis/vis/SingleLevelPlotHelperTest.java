package org.stanalysis.vis;

import org.stanalysis.io.formatv1.csv.CSVEnvelopeDecoderJTS;
import org.stanalysis.io.formatv1.csv.CSVFeatureReader;
import org.stanalysis.io.formatv1.function.SpatialFileRDD;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.spark.st_analysis.utils.JavaSparkTest;
import org.locationtech.jts.geom.Envelope;

import javax.imageio.ImageIO;
import java.awt.image.BufferedImage;
import java.io.*;

public class SingleLevelPlotHelperTest extends JavaSparkTest {

  public void testPlotLocalKeepRatio() throws IOException {
    Path inPath = new Path(scratchPath(), "in.rect");
    copyResource("/test.rect", new File(inPath.toString()));
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream dos = new DataOutputStream(baos);
    Configuration conf = new Configuration();
    conf.set(SpatialFileRDD.InputFormat(), "envelopek(2)");
    conf.set(CSVFeatureReader.FieldSeparator, ",");
    conf.set("mbr", "-180.0,-45.0,180.0,45.0");
    SingleLevelPlotHelper.plotLocal(inPath, dos, GeometricPlotter.class, 1000, 1000, true, conf);
    dos.close();

    BufferedImage i = ImageIO.read(new ByteArrayInputStream(baos.toByteArray()));
    assertEquals(1000, i.getWidth());
    assertEquals(250, i.getHeight());
  }

  public void testPlotLocalMercatorProjection() throws IOException {
    Path inPath = new Path(scratchPath(), "in.rect");
    copyResource("/test.rect", new File(inPath.toString()));
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream dos = new DataOutputStream(baos);
    Configuration conf = new Configuration();
    conf.set(SpatialFileRDD.InputFormat(), "envelopek(2)");
    conf.set(CSVFeatureReader.FieldSeparator, ",");
    conf.setBoolean(CommonVisualizationHelper.UseMercatorProjection, true);
    conf.set("mbr", "-180.0,-45.0,180.0,45.0");
    SingleLevelPlotHelper.plotLocal(inPath, dos, GeometricPlotter.class, 1000, 1000, true, conf);
    dos.close();

    BufferedImage i = ImageIO.read(new ByteArrayInputStream(baos.toByteArray()));
    assertEquals(1000.0, (double) i.getWidth(), 1.0);
    assertEquals(280.0, (double)i.getHeight(), 1.0);
  }

  public void testPlotLocalFilterWithBuffer() throws IOException {
    Path inPath = new Path(scratchPath(), "in.rect");
    copyResource("/test.rect", new File(inPath.toString()));
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream dos = new DataOutputStream(baos);
    Configuration conf = new Configuration();
    conf.set(SpatialFileRDD.InputFormat(), "envelopek(2)");
    conf.set(CSVFeatureReader.FieldSeparator, ",");
    conf.setInt(GeometricPlotter.PointSize, 10);
    conf.set("mbr", "-180.0,-45.0,180.0,45.0");
    SingleLevelPlotHelper.plotLocal(inPath, dos, GeometricPlotter.class, 360, 90, true, conf);
    dos.close();

    Envelope filterMBR = CSVEnvelopeDecoderJTS.instance.apply(conf.get(SpatialFileRDD.FilterMBR()), null);
    assertEquals(new Envelope(-190.0,190.0,-55.0,55.0), filterMBR);
  }
}