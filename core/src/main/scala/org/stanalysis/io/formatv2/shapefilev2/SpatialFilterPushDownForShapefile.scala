
package org.stanalysis.io.formatv2.shapefilev2

import org.stanalysis.common.enums.SpatialPredicate
import org.stanalysis.common.geoFunc.Circle
import org.stanalysis.io.formatv2.function.SupportsSpatialFilterPushDown
import org.apache.spark.sql.catalyst.expressions.{Expression, LessThan, LessThanOrEqual, Literal, PredicateHelper}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import org.apache.spark.sql.types.DoubleType
import org.apache.spark.sql.udf.function._
import org.apache.spark.sql.udt.GeometryDataType
import org.locationtech.jts.geom.{Envelope, Point}

object SpatialFilterPushDownForShapefile extends Rule[LogicalPlan] with PredicateHelper {
  def apply(plan: LogicalPlan): LogicalPlan = {
    plan transform {
      case f@Filter(condition, DataSourceV2ScanRelation(relation, scan, output,_)) if scan.isInstanceOf[SupportsSpatialFilterPushDown] =>
        condition match {
          case ST_Intersects(_) | ST_Crosses(_) | ST_Overlaps(_) | ST_Touches(_) =>
            val value = resolveLiteral(condition.children).get
            scan.asInstanceOf[SupportsSpatialFilterPushDown].pushDownSpatialFilter(GeometryDataType.deserialize(value).getEnvelopeInternal, SpatialPredicate.INTERSECTS)
            DataSourceV2ScanRelation(relation, scan, output)

          case ST_Equals(_) | ST_OrderingEquals(_) =>
            val value = resolveLiteral(condition.children).get
            scan.asInstanceOf[SupportsSpatialFilterPushDown].pushDownSpatialFilter(GeometryDataType.deserialize(value).getEnvelopeInternal, SpatialPredicate.COVERS)
            DataSourceV2ScanRelation(relation, scan, output)

          case ST_Contains(Seq(Literal(v, _), _)) =>
            scan.asInstanceOf[SupportsSpatialFilterPushDown].pushDownSpatialFilter(GeometryDataType.deserialize(v).getEnvelopeInternal, SpatialPredicate.INTERSECTS)
            DataSourceV2ScanRelation(relation, scan, output)
          case ST_Contains(Seq(_, Literal(v, _))) =>
            scan.asInstanceOf[SupportsSpatialFilterPushDown].pushDownSpatialFilter(GeometryDataType.deserialize(v).getEnvelopeInternal, SpatialPredicate.COVERS)
            DataSourceV2ScanRelation(relation, scan, output)

          case ST_Covers(Seq(Literal(v, _), _)) =>
            scan.asInstanceOf[SupportsSpatialFilterPushDown].pushDownSpatialFilter(GeometryDataType.deserialize(v).getEnvelopeInternal, SpatialPredicate.INTERSECTS)
            DataSourceV2ScanRelation(relation, scan, output)
          case ST_Covers(Seq(_, Literal(v, _))) =>
            scan.asInstanceOf[SupportsSpatialFilterPushDown].pushDownSpatialFilter(GeometryDataType.deserialize(v).getEnvelopeInternal, SpatialPredicate.COVERS)
            DataSourceV2ScanRelation(relation, scan, output)

          case ST_Within(Seq(Literal(v, _), _)) =>
            scan.asInstanceOf[SupportsSpatialFilterPushDown].pushDownSpatialFilter(GeometryDataType.deserialize(v).getEnvelopeInternal, SpatialPredicate.COVERS)
            DataSourceV2ScanRelation(relation, scan, output)
          case ST_Within(Seq(_, Literal(v, _))) =>
            scan.asInstanceOf[SupportsSpatialFilterPushDown].pushDownSpatialFilter(GeometryDataType.deserialize(v).getEnvelopeInternal, SpatialPredicate.INTERSECTS)
            DataSourceV2ScanRelation(relation, scan, output)

          case ST_CoveredBy(Seq(Literal(v, _), _)) =>
            scan.asInstanceOf[SupportsSpatialFilterPushDown].pushDownSpatialFilter(GeometryDataType.deserialize(v).getEnvelopeInternal, SpatialPredicate.COVERS)
            DataSourceV2ScanRelation(relation, scan, output)
          case ST_CoveredBy(Seq(_, Literal(v, _))) =>
            scan.asInstanceOf[SupportsSpatialFilterPushDown].pushDownSpatialFilter(GeometryDataType.deserialize(v).getEnvelopeInternal, SpatialPredicate.INTERSECTS)
            DataSourceV2ScanRelation(relation, scan, output)

          case LessThan(ST_Distance(distArgs), Literal(d, DoubleType)) =>
            val geom = GeometryDataType.deserialize(resolveLiteral(distArgs).get)
            val queryWindow: Envelope = geom match {
              case point: Point => new Circle(point, d.asInstanceOf[Double]).getEnvelopeInternal
              case _ =>
                val envelope = geom.getEnvelopeInternal
                envelope.expandBy(d.asInstanceOf[Double])
                envelope
            }
            scan.asInstanceOf[SupportsSpatialFilterPushDown].pushDownSpatialFilter(queryWindow, SpatialPredicate.INTERSECTS)
            DataSourceV2ScanRelation(relation, scan, output)

          case LessThanOrEqual(ST_Distance(distArgs), Literal(d, DoubleType)) =>
            val geom = GeometryDataType.deserialize(resolveLiteral(distArgs).get)
            val queryWindow: Envelope = geom match {
              case point: Point => new Circle(point, d.asInstanceOf[Double]).getEnvelopeInternal
              case _ =>
                val envelope = geom.getEnvelopeInternal
                envelope.expandBy(d.asInstanceOf[Double])
                envelope
            }
            scan.asInstanceOf[SupportsSpatialFilterPushDown].pushDownSpatialFilter(queryWindow, SpatialPredicate.INTERSECTS)
            DataSourceV2ScanRelation(relation, scan, output)
          case _ => f
        }
    }
  }

  private def resolveLiteral(expressions: Seq[Expression]): Option[Any] = {
    expressions match {
      case Seq(_, Literal(v, _)) => Some(v)
      case Seq(Literal(v, _), _) => Some(v)
      case _ => None
    }
  }

  // 1- Apply filter-refine to add ST_EnvelopeIntersects where possible
  //        var intermediatePlan = plan.transform {
  //          case Filter(ST_Intersects(Seq(left, right)), DataSourceV2ScanRelation(relation, scan, output, _)) if scan.isInstanceOf[SupportsSpatialFilterPushDown] =>
  //            Filter(ST_Intersects(Seq(left, right)), Filter(ST_EnvelopeIntersects(Seq(ST_MBR(Seq(left)), ST_MBR(Seq(right)))), DataSourceV2ScanRelation(relation, scan, output)))
  //        }
  //        // 2- Apply constant folding to calculate the MBR of literals if possible
  //        intermediatePlan = ConstantFolding.apply(intermediatePlan)
  //        // 3- Apply filter push-down into the reader
  //        intermediatePlan.transform {
  //          case Filter(ST_EnvelopeIntersects(Seq(Literal(envelope, EnvelopeDataType), _)), DataSourceV2ScanRelation(relation, scan, output, _)) if scan.isInstanceOf[SupportsSpatialFilterPushDown] =>
  //            scan.asInstanceOf[SupportsSpatialFilterPushDown].pushDownSpatialFilter(EnvelopeDataType.fromRow(envelope.asInstanceOf[InternalRow]))
  //            DataSourceV2ScanRelation(relation, scan, output)
  //          case Filter(ST_EnvelopeIntersects(Seq(_, Literal(envelope, EnvelopeDataType))), DataSourceV2ScanRelation(relation, scan, output, _)) if scan.isInstanceOf[SupportsSpatialFilterPushDown] =>
  //            scan.asInstanceOf[SupportsSpatialFilterPushDown].pushDownSpatialFilter(EnvelopeDataType.fromRow(envelope.asInstanceOf[InternalRow]))
  //            DataSourceV2ScanRelation(relation, scan, output)
  //        }


}
