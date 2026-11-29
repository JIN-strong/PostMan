
package org.stanalysis.core.operations;

import org.stanalysis.cli.JCLIOperation;
import org.stanalysis.cli.Main;
import org.stanalysis.common.util.STOptions;
import org.stanalysis.common.util.OperationHelper;
import org.stanalysis.common.util.OperationMetadata;
import org.stanalysis.core.statistics.Summary;
import org.stanalysis.core.statistics.Synopsis;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.st_analysis.utils.JavaSparkTest;

import java.io.File;
import java.io.IOException;

public class MainTest extends JavaSparkTest {

    public void testCommandLineOperationScala() throws IOException {
        Path inPath = new Path(scratchPath(), "test111.points");
        copyResource("/spark/test111.points", new File(inPath.toString()));
        Path outPath = new Path(scratchPath(), "test111.wkt_points");
        String[] args = {"cat", "iformat:point(0,1)", "oformat:wkt(0)", "separator:,",
                inPath.toString(), outPath.toString()};
        // Spark does not allow (by default) two concurrent contexts.
        // We close the current context and reopen it after the test is done
        closeSC();
        Summary.cachedSummaries().clear();
        Synopsis.cachedSynopses().clear();
        Main.main(args);
        FileSystem fs = outPath.getFileSystem(new Configuration());
        assertTrue("Output file not found", fs.exists(outPath));
        String[] lines = readFile(new Path(outPath, "part-00000.csv").toString());
        assertEquals(111, lines.length);
        assertEquals("POINT (101.7075756 3.2407152)", lines[0]);
    }

    public void testCommandLineWithAutodetect() throws IOException {
        Path inPath = new Path(scratchPath(), "test111.points");
        copyResource("/spark/test111.points", new File(inPath.toString()));
        Path outPath = new Path(scratchPath(), "test111.wkt_points");
        String[] args = {"cat", "oformat:wkt", inPath.toString(), outPath.toString()};
        // Spark does not allow (by default) two concurrent contexts.
        // We close the current context and reopen it after the test is done
        closeSC();
        Summary.cachedSummaries().clear();
        Synopsis.cachedSynopses().clear();
        Main.main(args);
        FileSystem fs = outPath.getFileSystem(new Configuration());
        assertTrue("Output file not found", fs.exists(outPath));
        String[] lines = readFile(new Path(outPath, "part-00000.csv").toString());
        assertEquals(111, lines.length);
        assertEquals("POINT (101.7075756 3.2407152)", lines[0]);
    }

    public void testCommandLineOperationScalaWithParameters() throws IOException {
        Path inPath1 = new Path(scratchPath(), "test111.points");
        Path inPath2 = new Path(scratchPath(), "test222.points");
        copyResource("/spark/test111.points", new File(inPath1.toString()));
        copyResource("/spark/test111.points", new File(inPath2.toString()));
        Path outPath = new Path(scratchPath(), "result");
        String[] args = {"sj", "iformat:point(0,1)", "separator:,", "SpatialJoin.method:bnlj",
                inPath1.toString(), inPath2.toString(), outPath.toString()};
        // Spark does not allow (by default) two concurrent contexts.
        // We close the current context and reopen it after the test is done
        closeSC();
        Summary.cachedSummaries().clear();
        Synopsis.cachedSynopses().clear();
        Main.main(args);
        FileSystem fs = outPath.getFileSystem(new Configuration());
        assertTrue("Output file not found", fs.exists(outPath));
    }

    public void testCommandLineOperationJava() {
        JavaMethod.methodRun = false;
        // Force the test operation into the configuration
        OperationHelper.readConfigurationXML("stanalysis.xml").get("Operations").add(JavaMethod.class.getName());
        String[] args = {"testjava"};
        // Spark does not allow (by default) two concurrent contexts.
        // We close the current context and reopen it after the test is done
        closeSC();
        Summary.cachedSummaries().clear();
        Synopsis.cachedSynopses().clear();
        Main.main(args);
        assertTrue("Method did not run correctly", JavaMethod.methodRun);
    }

    @OperationMetadata(shortName = "testjava", description = "...", inputArity = "0", outputArity = "0")
    public static class JavaMethod implements JCLIOperation {

        public static boolean methodRun = false;

        @Override
        public Object run(STOptions opts, String[] inputs, String[] outputs, JavaSparkContext sc) {
            methodRun = true;
            return null;
        }
    }

}