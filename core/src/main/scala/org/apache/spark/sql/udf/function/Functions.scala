package org.apache.spark.sql.udf.function

import org.stanalysis.common.STFunction
import org.stanalysis.common.geoFunc.FunctionsGeoTools
import org.stanalysis.common.geoFunc.sphere.{Haversine, Spheroid}
import org.stanalysis.core.spatialType.GeometryReader
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.expressions.{Expression, Generator, UnsafeArrayData}
import org.apache.spark.sql.catalyst.util.{ArrayData, GenericArrayData}
import org.apache.spark.sql.types._
import org.apache.spark.sql.udf.function.tool.InferrableFunctionConverter._
import org.apache.spark.sql.udf.function.tool.implicits._
import org.apache.spark.sql.udf.function.tool.{InferrableFunction, InferredExpression}
import org.apache.spark.sql.udt.{EnvelopeDataType, GeometryDataType}
import org.locationtech.jts.algorithm.MinimumBoundingCircle
import org.locationtech.jts.geom._

import scala.collection.mutable.ArrayBuffer
import scala.util.control.Breaks

/**
 * Make expression foldable by constant folding optimizer. If all children
 * expressions are foldable, then the expression itself is foldable.
 */
trait FoldableExpression extends Expression {
  override def foldable: Boolean = children.forall(_.foldable)
}

trait SerdeAware {
  def evalWithoutSerialization(input: InternalRow): Any
}

/**
 * Return the distance between two geometries.
 *
 * @param inputExpressions This function takes two geometries and calculates the distance between two objects.
 */
case class ST_Distance(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.distance _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}


case class ST_YMax(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.yMax _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_YMin(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.yMin _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return the Z maxima of the geometry.
 *
 * @param inputExpressions This function takes a geometry and returns the maximum of all Z-coordinate values.
 */
case class ST_ZMax(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.zMax _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return the Z minima of the geometry.
 *
 * @param inputExpressions This function takes a geometry and returns the minimum of all Z-coordinate values.
 */
case class ST_ZMin(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.zMin _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_3DDistance(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.distance3d _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return the concave hull of a Geometry.
 *
 * @param inputExpressions
 */
case class ST_ConcaveHull(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.concaveHull _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return the convex hull of a Geometry.
 *
 * @param inputExpressions
 */
case class ST_ConvexHull(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.convexHull _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return the number of Points in geometry.
 *
 * @param inputExpressions
 */
case class ST_NPoints(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.nPoints _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return the number of Dimensions in geometry.
 *
 * @param inputExpressions
 */
case class ST_NDims(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.nDims _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Returns a geometry/geography that represents all points whose distance from this Geometry/geography is less than or equal to distance.
 *
 * @param inputExpressions
 */
case class ST_Buffer(inputExpressions: Seq[Expression])
  extends InferredExpression(inferrableFunction2(STFunction.buffer), inferrableFunction3(STFunction.buffer)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}


/**
 * Return the bounding rectangle for a Geometry
 *
 * @param inputExpressions
 */
case class ST_Envelope(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.envelope _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return the length measurement of a Geometry
 *
 * @param inputExpressions
 */
case class ST_Length(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.length _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return the area measurement of a Geometry.
 *
 * @param inputExpressions
 */
case class ST_Area(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.area _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return mathematical centroid of a geometry.
 *
 * @param inputExpressions
 */
case class ST_Centroid(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.getCentroid _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Given a geometry, sourceEPSGcode, and targetEPSGcode, convert the geometry's Spatial Reference System / Coordinate Reference System.
 *
 * @param inputExpressions
 */
case class ST_Transform(inputExpressions: Seq[Expression])
  extends InferredExpression(inferrableFunction4(FunctionsGeoTools.transform), inferrableFunction3(FunctionsGeoTools.transform),
    inferrableFunction2(FunctionsGeoTools.transform)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return the intersection shape of two geometries. The return type is a geometry
 *
 * @param inputExpressions
 */
case class ST_Overlay_Intersection(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.intersection _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Given an invalid geometry, create a valid representation of the geometry.
 * See: http://lin-ear-th-inking.blogspot.com/2021/05/fixing-invalid-geometry-with-jts.html
 *
 * @param inputExpressions
 */
case class ST_MakeValid(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.makeValid _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if Geometry is valid.
 *
 * @param inputExpressions
 */
case class ST_IsValid(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.isValid _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if Geometry is simple.
 *
 * @param inputExpressions
 */
case class ST_IsSimple(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.isSimple _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Simplifies a geometry and ensures that the result is a valid geometry having the same dimension and number of components as the input,
 * and with the components having the same topological relationship.
 * The simplification uses a maximum-distance difference algorithm similar to the Douglas-Peucker algorithm.
 *
 * @param inputExpressions first arg is geometry
 *                         second arg is distance tolerance for the simplification(all vertices in the simplified geometry will be within this distance of the original geometry)
 */
case class ST_SimplifyPreserveTopology(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.simplifyPreserveTopology _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Reduce the precision of the given geometry to the given number of decimal places
 *
 * @param inputExpressions The first arg is a geom and the second arg is an integer scale, specifying the number of decimal places of the new coordinate. The last decimal place will
 *                         be rounded to the nearest number.
 */
case class ST_ReducePrecision(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.reducePrecision _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_AsText(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.asWKT _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_AsGeoJSON(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.asGeoJson _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_AsBinary(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.asWKB _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_AsEWKB(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.asEWKB _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_SRID(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.getSRID _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_SetSRID(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.setSRID _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_GeometryType(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.geometryType _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Returns a LineString formed by sewing together the constituent line work of a MULTILINESTRING.
 * Only works for MultiLineString. Using other geometry will return GEOMETRYCOLLECTION EMPTY
 * If the MultiLineString is can't be merged, the original multilinestring is returned
 *
 * @param inputExpressions Geometry
 */
case class ST_LineMerge(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.lineMerge _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_Azimuth(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.azimuth _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_X(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.x _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}


case class ST_Y(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.y _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_Z(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.z _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_StartPoint(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.startPoint _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_Boundary(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.boundary _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}


case class ST_MinimumBoundingRadius(inputExpressions: Seq[Expression])
  extends Expression with FoldableExpression with CodegenFallback {

  private val geometryFactory = new GeometryFactory()

  override def nullable: Boolean = true

  override def eval(input: InternalRow): Any = {
    val expr = inputExpressions(0)
    val geometry = expr match {
      case s: SerdeAware => s.evalWithoutSerialization(input)
      case _ => expr.toGeometry(input)
    }

    geometry match {
      case geometry: Geometry => getMinimumBoundingRadius(geometry)
      case _ => null
    }
  }

  private def getMinimumBoundingRadius(geom: Geometry): InternalRow = {
    val minimumBoundingCircle = new MinimumBoundingCircle(geom)
    val centerPoint = geometryFactory.createPoint(minimumBoundingCircle.getCentre)
    InternalRow(centerPoint.toGenericArrayData, minimumBoundingCircle.getRadius)
  }

  override def dataType: DataType = DataTypes.createStructType(
    Array(
      DataTypes.createStructField("center", GeometryDataType, false),
      DataTypes.createStructField("radius", DataTypes.DoubleType, false)
    )
  )

  override def children: Seq[Expression] = inputExpressions

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}


case class ST_MinimumBoundingCircle(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.minimumBoundingCircle _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}


/**
 * Return a linestring being a substring of the input one starting and ending at the given fractions of total 2d length.
 * Second and third arguments are Double values between 0 and 1. This only works with LINESTRINGs.
 *
 * @param inputExpressions
 */
case class ST_LineSubstring(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.lineSubString _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Returns a point interpolated along a line. First argument must be a LINESTRING.
 * Second argument is a Double between 0 and 1 representing fraction of
 * total linestring length the point has to be located.
 *
 * @param inputExpressions
 */
case class ST_LineInterpolatePoint(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.lineInterpolatePoint _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_EndPoint(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.endPoint _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_ExteriorRing(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.exteriorRing _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}


case class ST_GeometryN(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.geometryN _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_InteriorRingN(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.interiorRingN _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_Dump(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.dump _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_DumpPoints(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.dumpPoints _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}


case class ST_IsClosed(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.isClosed _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_NumInteriorRings(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.numInteriorRings _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_AddPoint(inputExpressions: Seq[Expression])
  extends InferredExpression(inferrableFunction3(STFunction.addPoint)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_RemovePoint(inputExpressions: Seq[Expression])
  extends InferredExpression(inferrableFunction2(STFunction.removePoint)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_SetPoint(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.setPoint _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_ClosestPoint(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.closestPoint _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_IsRing(inputExpressions: Seq[Expression])
  extends InferredExpression(ST_IsRing.isRing _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

object ST_IsRing {
  def isRing(geom: Geometry): Option[Boolean] = {
    geom match {
      case _: LineString => Some(STFunction.isRing(geom))
      case _ => None
    }
  }
}

/**
 * Returns the number of Geometries. If geometry is a GEOMETRYCOLLECTION (or MULTI*) return the number of geometries,
 * for single geometries will return 1
 *
 * This method implements the SQL/MM specification. SQL-MM 3: 9.1.4
 *
 * @param inputExpressions Geometry
 */
case class ST_NumGeometries(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.numGeometries _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Returns a version of the given geometry with X and Y axis flipped.
 *
 * @param inputExpressions Geometry
 */
case class ST_FlipCoordinates(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.flipCoordinates _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_SubDivide(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.subDivide _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_SubDivideExplode(children: Seq[Expression])
  extends Generator with CodegenFallback {
  children.validateLength(2)

  override def eval(input: InternalRow): TraversableOnce[InternalRow] = {
    val geometryRaw = children.head
    val maxVerticesRaw = children(1)
    geometryRaw.toGeometry(input) match {
      case geom: Geometry => ArrayData.toArrayData(
        STFunction.subDivide(geom, maxVerticesRaw.toInt(input)).map(_.toGenericArrayData)
      )
        STFunction.subDivide(geom, maxVerticesRaw.toInt(input)).map(_.toGenericArrayData).map(InternalRow(_))
      case _ => new Array[InternalRow](0)
    }
  }

  override def elementSchema: StructType = {
    new StructType()
      .add("geom", GeometryDataType, true)
  }

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(children = newChildren)
  }
}

case class ST_MakeLine(inputExpressions: Seq[Expression])
  extends InferredExpression(inferrableFunction2(STFunction.makeLine), inferrableFunction1(STFunction.makeLine)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_Polygon(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.makepolygonWithSRID _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_MakePolygon(inputExpressions: Seq[Expression])
  extends InferredExpression(InferrableFunction.allowRightNull(STFunction.makePolygon)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_GeoHash(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.geohash _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return the difference between geometry A and B
 *
 * @param inputExpressions
 */
case class ST_Overlay_Difference(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.difference _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return the symmetrical difference between geometry A and B
 *
 * @param inputExpressions
 */
case class ST_Overlay_SymDifference(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.symDifference _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return the union of geometry A and B
 *
 * @param inputExpressions
 */
case class ST_Overlay_Union(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.union _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_Multi(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.createMultiGeometryFromOneElement _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Returns a POINT guaranteed to lie on the surface.
 *
 * @param inputExpressions Geometry
 */
case class ST_PointOnSurface(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.pointOnSurface _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Returns the geometry with vertex order reversed
 *
 * @param inputExpressions
 */
case class ST_Reverse(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.reverse _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Returns the nth point in the geometry, provided it is a linestring
 *
 * @param inputExpressions sequence of 2 input arguments, a geometry and a value 'n'
 */
case class ST_PointN(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.pointN _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/*
* Forces the geometries into a "2-dimensional mode" so that all output representations will only have the X and Y coordinates.
*
* @param inputExpressions
*/
case class ST_Force_2D(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.force2D _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Returns the geometry in EWKT format
 *
 * @param inputExpressions
 */
case class ST_AsEWKT(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.asEWKT _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_AsGML(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.asGML _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_AsKML(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.asKML _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if Geometry is empty geometry.
 *
 * @param inputExpressions
 */
case class ST_IsEmpty(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.isEmpty _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if returning Max X coordinate value.
 *
 * @param inputExpressions
 */
case class ST_XMax(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.xMax _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if returning Min X coordinate value.
 *
 * @param inputExpressions
 */
case class ST_XMin(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.xMin _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}


/**
 * Returns the areal geometry formed by the constituent linework of the input geometry assuming all inner geometries represent holes
 *
 * @param inputExpressions
 */
case class ST_BuildArea(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.buildArea _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Returns the input geometry in its normalized form.
 *
 * @param inputExpressions
 */
case class ST_Normalize(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.normalize _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Returns the LineString geometry given a MultiPoint geometry
 *
 * @param inputExpressions
 */
case class ST_LineFromMultiPoint(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.lineFromMultiPoint _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Returns a multi-geometry that is the result of splitting the input geometry by the blade geometry
 *
 * @param inputExpressions
 */
case class ST_Split(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.split _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_S2CellIDs(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.s2CellIDs _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_H3CellIDs(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.h3CellIDs _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_H3CellDistance(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.h3CellDistance _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_H3KRing(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.h3KRing _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_H3ToGeom(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.h3ToGeom _) with FoldableExpression {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_CollectionExtract(inputExpressions: Seq[Expression])
  extends InferredExpression(InferrableFunction.allowRightNull(STFunction.collectionExtract)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}


/**
 * Returns a POINT Computes the approximate geometric median of a MultiPoint geometry using the Weiszfeld algorithm.
 * The geometric median provides a centrality measure that is less sensitive to outlier points than the centroid.
 *
 * @param inputExpressions Geometry
 */
case class ST_GeometricMedian(inputExpressions: Seq[Expression])
  extends InferredExpression(inferrableFunction4(STFunction.geometricMedian)) with FoldableExpression {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_DistanceSphere(inputExpressions: Seq[Expression])
  extends InferredExpression(inferrableFunction2(Haversine.distance), inferrableFunction3(Haversine.distance)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_DistanceSpheroid(inputExpressions: Seq[Expression])
  extends InferredExpression(Spheroid.distance _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_AreaSpheroid(inputExpressions: Seq[Expression])
  extends InferredExpression(Spheroid.area _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_LengthSpheroid(inputExpressions: Seq[Expression])
  extends InferredExpression(Spheroid.length _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_NumPoints(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.numPoints _) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_LineStartPoint(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.lineStartPoint _) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_LineEndPoint(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.lineEndPoint _) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_Force3D(inputExpressions: Seq[Expression])
  extends InferredExpression(inferrableFunction2(STFunction.force3D)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_NRings(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.nRings _) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_Translate(inputExpressions: Seq[Expression])
  extends InferredExpression(inferrableFunction4(STFunction.translate)) with FoldableExpression {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_VoronoiPolygons(inputExpressions: Seq[Expression])
  extends InferredExpression(nullTolerantInferrableFunction3(FunctionsGeoTools.voronoiPolygons)) with FoldableExpression {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_FrechetDistance(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.frechetDistance _) with FoldableExpression {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_Affine(inputExpressions: Seq[Expression])
  extends InferredExpression(inferrableFunction13(STFunction.affine), inferrableFunction7(STFunction.affine)) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_Dimension(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.dimension _) with FoldableExpression {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_BoundingDiagonal(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.boundingDiagonal _) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_HausdorffDistance(inputExpressions: Seq[Expression])
  extends InferredExpression(inferrableFunction3(STFunction.hausdorffDistance), inferrableFunction2(STFunction.hausdorffDistance)) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_Angle(inputExpressions: Seq[Expression])
  extends InferredExpression(inferrableFunction4(STFunction.angle _), inferrableFunction3(STFunction.angle _), inferrableFunction2(STFunction.angle _)) with FoldableExpression {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class GeometryType(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.geometryTypeWithMeasured _) with FoldableExpression {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_Degrees(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.degrees _) with FoldableExpression {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return the number of ddimensions in geometry.
 *
 * @param inputExpressions
 * */
case class ST_CoordDim(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.nDims _) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Returns True if geometry is a collection of geometries
 *
 * @param inputExpressions
 */
case class ST_IsCollection(inputExpressions: Seq[Expression])
  extends InferredExpression(STFunction.isCollection _) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_IsRectangle(inputExpressions: Seq[Expression])
  extends InferredExpression(SpatialFunctions.ST_IsRectangle) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_WithinDistance(inputExpressions: Seq[Expression])
  extends InferredExpression(SpatialFunctions.ST_WithinDistance) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_BoundaryDimension(inputExpressions: Seq[Expression])
  extends InferredExpression(SpatialFunctions.ST_BoundaryDimension) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_KernelDensity(inputExpressions: Seq[Expression])
  extends InferredExpression(inferrableFunction2(STFunction.kernelDensity) ){
    protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression = {
      copy(inputExpressions = newChildren)
    }
  }


case class ST_BreakLine(inputExpressions: Seq[Expression]) extends Expression with CodegenFallback {
  /** Geometry factory to create geometries */
  val geometryFactory: GeometryFactory = GeometryReader.DefaultGeometryFactory

  val inputArity: Int = 1

  override def checkInputDataTypes(): TypeCheckResult = {
    if (inputExpressions.length == inputArity && inputExpressions.forall(_.dataType == GeometryDataType))
      TypeCheckResult.TypeCheckSuccess
    else
      TypeCheckResult.TypeCheckFailure(s"Function $prettyName expects $inputArity geometry arguments")
  }

  override def children: Seq[Expression] = inputExpressions

  override def nullable: Boolean = false

  override def foldable: Boolean = inputExpressions.forall(_.foldable)

  override def dataType: DataType = ArrayType(GeometryDataType)

  override def eval(input: InternalRow): Any = {
    val geometries: Seq[Geometry] = inputExpressions.map(e =>
      GeometryDataType.getGeometryFromArray(e.eval(input).asInstanceOf[Array[Byte]]))
    val segments = performFunction(geometries)
    val result = segments.map(e => GeometryDataType.setGeometryInRow(e))
    new GenericArrayData(result)
  }

  /**
   *
   * @param geometries geometry array
   * @return
   */
  def performFunction(geometries: Seq[Geometry]): Array[LineString] = {
    val coordinates = geometries.head.getCoordinates
    var result: Array[LineString] = null
    if (coordinates.length > 1) {
      result = new Array[LineString](coordinates.length - 1)
      for (i <- 0 to coordinates.length - 2) {
        result(i) = geometryFactory.createLineString(Array(coordinates(i), coordinates(i + 1)))
      }
    }
    result
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression = copy(newChildren)
}

case class ST_Collect(inputExpressions: Seq[Expression])
  extends Expression
    with SerdeAware
    with CodegenFallback {
  assert(inputExpressions.nonEmpty)

  override def nullable: Boolean = true

  override def eval(input: InternalRow): Any = {
    evalWithoutSerialization(input).asInstanceOf[Geometry].toGenericArrayData
  }

  override def evalWithoutSerialization(input: InternalRow): Any = {
    val firstElement = inputExpressions.head

    firstElement.dataType match {
      case ArrayType(elementType, _) =>
        elementType match {
          case _: GeometryDataType =>
            val data = firstElement.eval(input).asInstanceOf[ArrayData]
            val numElements = data.numElements()
            val geomElements = (0 until numElements)
              .map(element => data.getBinary(element))
              .filter(_ != null)
              .map(_.toGeometry)

            STFunction.createMultiGeometry(geomElements.toArray)
          case _ => STFunction.createMultiGeometry(Array())
        }
      case _ =>
        val geomElements =
          inputExpressions.map(_.toGeometry(input)).filter(_ != null)
        STFunction.createMultiGeometry(geomElements.toArray)
    }
  }

  override def dataType: DataType = GeometryDataType

  override def children: Seq[Expression] = inputExpressions

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }

}

case class ST_Connect(inputExpressions: Seq[Expression]) extends Expression with CodegenFallback {
  /** Geometry factory to create geometries */
  val geometryFactory: GeometryFactory = GeometryReader.DefaultGeometryFactory

  val inputArity: Int = 3

  override def checkInputDataTypes(): TypeCheckResult = {
    if (inputArity == -1 || inputExpressions.length == inputArity)
      TypeCheckResult.TypeCheckSuccess
    else
      TypeCheckResult.TypeCheckFailure(s"Function $prettyName expects $inputArity inputs but received ${inputExpressions.length}")
  }

  override def children: Seq[Expression] = inputExpressions

  override def nullable: Boolean = false

  override def foldable: Boolean = inputExpressions.forall(_.foldable)

  override def dataType: DataType = GeometryDataType

  override def eval(input: InternalRow): Any = {
    val inputValues: Seq[Any] = inputExpressions.map(e => e.eval(input))
    val input1 = inputValues.head.asInstanceOf[UnsafeArrayData]
    val input2 = inputValues(1).asInstanceOf[UnsafeArrayData]
    val input3 = inputValues(2).asInstanceOf[UnsafeArrayData]
    val result: Geometry = performFunction(input1, input2, input3)
    GeometryDataType.setGeometryInRow(result)
  }

  def performFunction(input1: UnsafeArrayData, input2: UnsafeArrayData, input3: UnsafeArrayData): Geometry = {
    val firstIdsItr = input1.toLongArray.iterator
    val lastIdsItr = input2.toLongArray.iterator
    val geometriesItr = input3.toObjectArray(GeometryDataType).iterator

    val createdShapes = ArrayBuffer[Geometry]()
    val linestrings = ArrayBuffer[LineString]()
    val firstIds = ArrayBuffer[Long]()
    val lastIds = ArrayBuffer[Long]()

    while (firstIdsItr.hasNext && lastIdsItr.hasNext && geometriesItr.hasNext) {
      val firstId = firstIdsItr.next()
      val lastId = lastIdsItr.next()
      val geometry = GeometryDataType.deserialize(geometriesItr.next())

      geometry match {
        case _: Polygon =>
          createdShapes.append(geometry)
        case _: LineString =>
          linestrings.append(geometry.asInstanceOf[LineString])
          firstIds.append(firstId)
          lastIds.append(lastId)
        case _ => if (geometry.isEmpty) {
          // Skip empty geometries
        } else {
          throw new IllegalArgumentException("Cannot connect shapes of type " + geometry.getClass)
        }
      }
    }

    if (firstIdsItr.hasNext || lastIdsItr.hasNext || geometriesItr.hasNext) {
      throw new IllegalArgumentException("All parameters should be of the same size ()")
    }

    val connected_lines = ArrayBuffer[LineString]()
    var sumPoints = 0
    val reverse = ArrayBuffer[Boolean]()
    var first_point_id: Long = -1
    var last_point_id: Long = -1

    while (linestrings.nonEmpty) {
      val size_before = connected_lines.size
      var i = 0
      while (i < linestrings.size) {
        if (connected_lines.isEmpty) {
          // First linestring
          first_point_id = firstIds.remove(i)
          last_point_id = lastIds.remove(i)
          reverse.append(false)
          sumPoints += linestrings(i).getNumPoints
          connected_lines.append(linestrings.remove(i))
        } else if (lastIds(i) == first_point_id) {
          // This linestring goes to the beginning of the list as-is
          lastIds.remove(i)
          first_point_id = firstIds.remove(i)
          sumPoints += linestrings(i).getNumPoints
          connected_lines.prepend(linestrings.remove(i))
          reverse.prepend(false)
        } else if (firstIds(i) == first_point_id) {
          // Should go to the beginning after being reversed
          firstIds.remove(i)
          first_point_id = lastIds.remove(i)
          sumPoints += linestrings(i).getNumPoints
          connected_lines.prepend(linestrings.remove(i))
          reverse.prepend(true)
        } else if (firstIds(i) == last_point_id) {
          // This linestring goes to the end of the list as-is
          firstIds.remove(i)
          last_point_id = lastIds.remove(i)
          sumPoints += linestrings(i).getNumPoints
          connected_lines.append(linestrings.remove(i))
          reverse.append(false)
        } else if (lastIds(i) == last_point_id) {
          // Should go to the end after being reversed
          lastIds.remove(i)
          last_point_id = firstIds.remove(i)
          sumPoints += linestrings(i).getNumPoints
          connected_lines.append(linestrings.remove(i))
          reverse.append(true)
        } else {
          i += 1
        }
      }

      if (connected_lines.length == size_before || linestrings.isEmpty) {
        // Cannot connect any more lines to the current block. Emit as a shape
        val isPolygon = first_point_id == last_point_id
        val points: Array[Coordinate] = new Array[Coordinate](sumPoints - connected_lines.length + 1)
        var n = 0
        for (i <- connected_lines.indices) {
          val linestring = connected_lines(i)
          val isReverse = reverse(i)
          val last_i = if (i == connected_lines.length - 1) linestring.getNumPoints else linestring.getNumPoints - 1
          var i_point = 0
          while (i_point < last_i) {
            points(n) = linestring.getPointN(if (isReverse) linestring.getNumPoints - 1 - i_point else i_point).getCoordinate
            n += 1
            i_point += 1
          }
        }

        createdShapes.append(
          if (isPolygon && points.length >= 4) geometryFactory.createPolygon(points)
          else geometryFactory.createLineString(points))

        // Re-initialize all data structures to connect remaining lines
        if (linestrings.nonEmpty) {
          connected_lines.clear
          reverse.clear
          sumPoints = 0
        }
      }
    }

    if (createdShapes.length == 1) {
      createdShapes.head
    } else if (createdShapes.length > 1) {
      val loop = new Breaks
      var allPolygons = false
      var allLineStrings = false
      loop.breakable {
        for (i <- createdShapes.indices) {
          if (i == 0) {
            if (createdShapes(i).isInstanceOf[Polygon]) {
              allPolygons = true
            } else {
              allLineStrings = true
            }
          } else {
            if (createdShapes(i).isInstanceOf[Polygon] && allLineStrings ||
              createdShapes(i).isInstanceOf[LineString] && allPolygons) {
              allLineStrings = false
              allPolygons = false
              loop.break
            }
          }
        }
      }
      if (allLineStrings) {
        val createdLineStrings = ArrayBuffer[LineString]()
        for (geometry <- createdShapes) {
          createdLineStrings.append(geometry.asInstanceOf[LineString])
        }
        geometryFactory.createMultiLineString(createdLineStrings.toArray)
      } else if (allPolygons) {
        val createdPolygons = ArrayBuffer[Polygon]()
        for (geometry <- createdShapes) {
          createdPolygons.append(geometry.asInstanceOf[Polygon])
        }
        geometryFactory.createMultiPolygon(createdPolygons.toArray)
      } else {
        geometryFactory.createGeometryCollection(createdShapes.toArray)
      }
    } else {
      throw new IllegalArgumentException("No shapes to connect")
    }
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression = copy(newChildren)
}

case class ST_MBR(inputExpressions: Seq[Expression])
  extends Expression with CodegenFallback {

  override def checkInputDataTypes(): TypeCheckResult = {
    if (inputExpressions.length == 1)
      TypeCheckResult.TypeCheckSuccess
    else
      TypeCheckResult.TypeCheckFailure(s"Function $prettyName expects one input but received ${inputExpressions.length}")
  }

  override def children: Seq[Expression] = inputExpressions

  override def nullable: Boolean = false

  override def foldable: Boolean = inputExpressions.forall(_.foldable)

  override def dataType: DataType = EnvelopeDataType

  override def eval(input: InternalRow): Any = {
    val geometry = GeometryDataType.getGeometryFromArray(inputExpressions.head.eval(input).asInstanceOf[Array[Byte]])
    val envelope = geometry.getEnvelopeInternal
    InternalRow.apply(envelope.getMinX, envelope.getMinY, envelope.getMaxX, envelope.getMaxY)
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression = copy(newChildren)


}

private object SpatialFunctions {
  /** Tests if a geometry is an orthogonal rectangle */
  val ST_IsRectangle: Geometry => Boolean = (geom: Geometry) => geom.isRectangle

  /** Tests if the distance between the two geometries is within the given range */
  val ST_WithinDistance: (Geometry, Geometry, Double) => Boolean =
    (geom1: Geometry, geom2: Geometry, distance: Double) => geom1.isWithinDistance(geom2, distance)

  val ST_BoundaryDimension: Geometry => Int = (geom: Geometry) => geom.getBoundaryDimension
}