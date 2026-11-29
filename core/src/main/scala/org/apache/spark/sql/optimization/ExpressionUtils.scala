
package org.apache.spark.sql.optimization

import org.apache.spark.sql.catalyst.expressions.{And, Expression}

/**
 * This class contains helper methods for transforming catalyst expressions.
 */
object ExpressionUtils {
  /**
   * This is a polyfill for running on Spark 3.0 while compiling against Spark 3.3. We'd really like to mixin
   * `PredicateHelper` here, but the class hierarchy of `PredicateHelper` has changed between Spark 3.0 and 3.3 so
   * it would raise `java.lang.ClassNotFoundException: org.apache.spark.sql.catalyst.expressions.AliasHelper`
   * at runtime on Spark 3.0.
   *
   * @param condition filter condition to split
   * @return A list of conjunctive conditions
   */
  def splitConjunctivePredicates(condition: Expression): Seq[Expression] = {
    condition match {
      case And(cond1, cond2) =>
        splitConjunctivePredicates(cond1) ++ splitConjunctivePredicates(cond2)
      case other => other :: Nil
    }
  }
}
