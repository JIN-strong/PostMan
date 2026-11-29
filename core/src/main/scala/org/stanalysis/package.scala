
package org

import org.stanalysis.core.CGOperationsMixin
import org.stanalysis.core.partitioner.IndexMixin
import org.stanalysis.io.formatv1.function.ReadWriteMixin
import org.stanalysis.operations.analyst.AnalystMixin
import org.stanalysis.operations.query.QueryMixin
import org.apache.spark.sql.udf.dataFrameAPI.DataframeMixin$

/**
 * Contains implicit conversions that simplify the access to spatial functions in stAnalysis.
 * To use it, add the following command to your Scala program.
 *
 * import org.stanalysis._
 */
package object stanalysis extends ReadWriteMixin
  with CGOperationsMixin
  with IndexMixin
  with QueryMixin
  with AnalystMixin
  with DataframeMixin$