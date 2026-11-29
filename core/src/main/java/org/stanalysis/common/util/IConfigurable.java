
package org.stanalysis.common.util;

import java.util.Stack;

/**
 * Interface for objects that can be configured
 * @see OperationMetadata
 */
public interface IConfigurable {

  /**
   * Setup the operation before it runs. At this step, the job can modify the user options, if needed, and can throw
   * an exception of it cannot run.
   * @param opts the user-defined options to initialize to
   */
  default void setup(STOptions opts) {}

  /**
   * Add any dependent classes to inherit their parameters based on the user options.
   * This can be helpful when some parameters can only be determined based on some other user parameters.
   * For example, if a specific index or a specific input format supports any additional parameters.
   * @param opts the user-provided options for this class.
   * @param classes the list of classes to add
   */
  default void addDependentClasses(STOptions opts, Stack<Class<?>> classes) {}
}
