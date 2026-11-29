
package org.stanalysis.io.formatv1.otherFormat;

import org.stanalysis.io.formatv1.function.FeatureWriter;
import org.apache.hadoop.conf.Configuration;

import java.io.IOException;
import java.io.OutputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

@FeatureWriter.Metadata(extension = ".kmz", shortName = "kmz")
public class KMZFeatureWriter extends KMLFeatureWriter {

  @Override
  public void initialize(OutputStream out, Configuration conf) throws IOException {
    ZipOutputStream zipOut = new ZipOutputStream(out);
    String kmlFileName = outPath == null? "index.kml" : outPath.getName();
    ZipEntry zipEntry = new ZipEntry(kmlFileName);
    zipOut.putNextEntry(zipEntry);
    super.initialize(zipOut, conf);
  }

  @Override
  public void close() throws IOException, InterruptedException {
    super.close();
  }
}
