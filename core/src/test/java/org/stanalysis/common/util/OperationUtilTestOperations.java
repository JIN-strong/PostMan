
package org.stanalysis.common.util;


import org.stanalysis.cli.CLIOperation;
import org.stanalysis.cli.JCLIOperation;
import org.apache.spark.SparkContext;
import org.apache.spark.api.java.JavaSparkContext;

import java.io.IOException;
import java.util.Stack;

public class OperationUtilTestOperations {


  @OperationMetadata(shortName = "baseclass", description = "...")
  public static class TestBaseClass implements JCLIOperation {
    @OperationParam(
        description = "description",
        defaultValue = "false"
    )
    public static final String Param1 = "param1";

    @Override
    public Object run(STOptions opts, String[] inputs, String[] outputs, JavaSparkContext sc) throws IOException {
      return null;
    }
  }

  @OperationMetadata(shortName = "subclass", description = "...", inheritParams = {TestBaseClass.class})
  public static class TestSubClass implements CLIOperation {
    @OperationParam(
        description = "description",
        defaultValue = "false"
    )
    public static final String Param2 = "param2";

    @Override
    public Object run(STOptions opts, String[] inputs, String[] outputs, SparkContext sc) throws IOException {
      return null;
    }
  }

  @OperationMetadata(shortName = "subclass", description = "...")
  public static class TestSubClass3 implements JCLIOperation {
    @OperationParam(
        description = "description",
        defaultValue = "false"
    )
    public static final String Param3 = "param3";

    @Override
    public void addDependentClasses(STOptions opts, Stack<Class<?>> classes) {
      classes.add(TestBaseClass.class);
    }

    @Override
    public Object run(STOptions opts, String[] inputs, String[] outputs, JavaSparkContext sc) throws IOException {
      return null;
    }
  }
}