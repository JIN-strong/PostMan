
package org.stanalysis.io.formatv1.function;

import org.stanalysis.common.util.STOptions;
import org.stanalysis.common.util.IConfigurable;

import java.util.Stack;

/**
 * Writes the output files as configured by the user
 */
public class SpatialOutputFormat implements IConfigurable {


  /**
   * Adds the FeatureWriter class assigned in the user options to the list of classes with parameters
   * @param opts user options
   * @param parameterClasses (output) the dependent classes will be added to this list
   */
  @Override
  public void addDependentClasses(STOptions opts, Stack<Class<?>> parameterClasses) {
    parameterClasses.push(SpatialWriter$.class);
  }

}
