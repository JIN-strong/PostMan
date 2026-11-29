package org.apache.spark.sql.udf.function

import org.stanalysis.common.Constructors
import org.stanalysis.common.enums.FileDataSplitter
import org.stanalysis.core.spatialType.{EnvelopeND, GeometryReader}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.expressions.{Expression, ImplicitCastInputTypes}
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.types._
import org.apache.spark.sql.udf.function.tool.InferrableFunctionConverter._
import org.apache.spark.sql.udf.function.tool.implicits.GeometryEnhancer
import org.apache.spark.sql.udf.function.tool.{GeometrySerializer, InferrableFunction, InferredExpression}
import org.apache.spark.sql.udt.GeometryDataType
import org.apache.spark.unsafe.types.UTF8String
import org.locationtech.jts.geom.{Coordinate, Envelope, Geometry, GeometryFactory}

import scala.util.control.Breaks

/**
 * Return a point from a string. The string must be plain string and each coordinate must be separated by a delimiter.
 *
 * @param inputExpressions This function takes 2 parameters. The first parameter is the input geometry
 *                         string, the second parameter is the delimiter. String format should be similar to CSV/TSV
 */
case class ST_PointFromText(inputExpressions: Seq[Expression])
  extends InferredExpression(Constructors.pointFromText _) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return a polygon from a string. The string must be plain string and each coordinate must be separated by a delimiter.
 *
 * @param inputExpressions
 */
case class ST_PolygonFromText(inputExpressions: Seq[Expression])
  extends InferredExpression(Constructors.polygonFromText _) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return a line from a string. The string must be plain string and each coordinate must be separated by a delimiter.
 *
 * @param inputExpressions
 */
case class ST_LineFromText(inputExpressions: Seq[Expression])
  extends InferredExpression(Constructors.lineFromText _) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return a linestring from a string. The string must be plain string and each coordinate must be separated by a delimiter.
 *
 * @param inputExpressions
 */
case class ST_LineStringFromText(inputExpressions: Seq[Expression])
  extends InferredExpression(Constructors.lineStringFromText _) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return a Geometry from a WKT string
 *
 * @param inputExpressions This function takes a geometry string and a srid. The string format must be WKT.
 */
case class ST_GeomFromWKT(inputExpressions: Seq[Expression])
  extends InferredExpression(Constructors.geomFromWKT _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return a Geometry from a OGC Extended WKT string
 *
 * @param inputExpressions This function takes a geometry string. The string format must be OGC Extended Well-Known text (EWKT) representation.
 */
case class ST_GeomFromEWKT(inputExpressions: Seq[Expression])
  extends InferredExpression(Constructors.geomFromEWKT _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}


/**
 * Return a Geometry from a WKT string
 *
 * @param inputExpressions This function takes a geometry string and a srid. The string format must be WKT.
 */
case class ST_GeomFromText(inputExpressions: Seq[Expression])
  extends InferredExpression(Constructors.geomFromWKT _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}


/**
 * Return a Geometry from a WKB string
 *
 * @param inputExpressions This function takes 1 parameter which is the utf-8 encoded geometry wkb string or the binary wkb array.
 */
case class ST_GeomFromWKB(inputExpressions: Seq[Expression])
  extends Expression with FoldableExpression with ImplicitCastInputTypes with CodegenFallback  {
  // This is an expression which takes one input expressions
  assert(inputExpressions.length == 1)

  override def nullable: Boolean = true

  override def eval(inputRow: InternalRow): Any = {
    (inputExpressions.head.eval(inputRow)) match {
      case (geomString: UTF8String) => {
        // Parse UTF-8 encoded wkb string
        Constructors.geomFromText(geomString.toString, FileDataSplitter.WKB).toGenericArrayData
      }
      case (wkb: Array[Byte]) => {
        // convert raw wkb byte array to geometry
        Constructors.geomFromWKB(wkb).toGenericArrayData
      }
      case null => null
    }
  }

  override def dataType: DataType = GeometryDataType

  override def inputTypes: Seq[AbstractDataType] = Seq(TypeCollection(StringType, BinaryType))

  override def children: Seq[Expression] = inputExpressions

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return a Geometry from a GeoJSON string
 *
 * @param inputExpressions This function takes 1 parameter which is the geometry string. The string format must be GeoJson.
 */
case class ST_GeomFromGeoJSON(inputExpressions: Seq[Expression])
  extends Expression with FoldableExpression with CodegenFallback {
  // This is an expression which takes one input expressions
  val minInputLength = 1
  assert(inputExpressions.length >= minInputLength)

  override def nullable: Boolean = false

  override def eval(inputRow: InternalRow): Any = {
    val geomString = inputExpressions.head.eval(inputRow).asInstanceOf[UTF8String].toString
    val geometry = Constructors.geomFromText(geomString, FileDataSplitter.GEOJSON)
    GeometrySerializer.serialize(geometry)
  }

  override def dataType: DataType = GeometryDataType

  override def children: Seq[Expression] = inputExpressions

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return a Point from X and Y
 *
 * @param inputExpressions This function takes 2 parameter which are point x, y.
 */
case class ST_Point(inputExpressions: Seq[Expression])
  extends InferredExpression(Constructors.point _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return a Point from X, Y, Z and srid
 *
 * @param inputExpressions This function takes 4 parameter which are point x, y, z and srid (default 0).
 */
case class ST_PointZ(inputExpressions: Seq[Expression])
  extends InferredExpression(Constructors.pointZ _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_MakePoint(inputExpressions: Seq[Expression])
  extends InferredExpression(nullTolerantInferrableFunction4(Constructors.makePoint)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return a polygon given minX,minY,maxX,maxY
 *
 * @param inputExpressions
 */
case class ST_PolygonFromEnvelope(inputExpressions: Seq[Expression])
  extends InferredExpression(Constructors.polygonFromEnvelope _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}


case class ST_GeomFromGeoHash(inputExpressions: Seq[Expression])
  extends InferredExpression(InferrableFunction.allowRightNull(Constructors.geomFromGeoHash)) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_GeomFromGML(inputExpressions: Seq[Expression])
  extends InferredExpression(Constructors.geomFromGML _) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_GeomFromKML(inputExpressions: Seq[Expression])
  extends InferredExpression(Constructors.geomFromKML _) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return a Geometry from a WKT string
 *
 * @param inputExpressions This function takes a geometry string and a srid. The string format must be WKT.
 */
case class ST_MPolyFromText(inputExpressions: Seq[Expression])
  extends InferredExpression(Constructors.mPolyFromText _) {
  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Return a Geometry from a WKT string
 *
 * @param inputExpressions This function takes a geometry string and a srid. The string format must be WKT.
 */
case class ST_MLineFromText(inputExpressions: Seq[Expression])
  extends InferredExpression(Constructors.mLineFromText _) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

case class ST_CreateLinePolygon(inputExpressions: Seq[Expression]) extends Expression with CodegenFallback {
  /** Geometry factory to create geometries */
  val geometryFactory: GeometryFactory = GeometryReader.DefaultGeometryFactory

  override def checkInputDataTypes(): TypeCheckResult = {
    if (inputExpressions.nonEmpty && inputExpressions.length <= 3)
      TypeCheckResult.TypeCheckSuccess
    else
      TypeCheckResult.TypeCheckFailure(s"Function $prettyName expects 1 - 3 inputs but received ${inputExpressions.length}")
  }

  override def children: Seq[Expression] = inputExpressions

  override def nullable: Boolean = false

  override def foldable: Boolean = inputExpressions.forall(_.foldable)

  override def dataType: DataType = GeometryDataType

  override def eval(input: InternalRow): Any = {
    val inputValues: Seq[Any] = inputExpressions.map(e => e.eval(input))
    val coordinates = inputValues.head.asInstanceOf[Array[Byte]]
    var pointIDs: Array[Byte] = null
    var pos: Array[Byte] = null
    if (inputValues.length > 1) {
      pointIDs = inputValues(1).asInstanceOf[Array[Byte]]
      if (inputValues.length == 3) {
        pos = inputValues(2).asInstanceOf[Array[Byte]]
      }
    }
    val result: Geometry = performFunction(ArrayData.toArrayData(coordinates), ArrayData.toArrayData(pointIDs), ArrayData.toArrayData(pos))
    GeometryDataType.setGeometryInRow(result)
  }

  /**
   *
   * @param pointIDs    point ID array
   * @param coordinates coordinates array
   * @param pos         position index array. If you do not need pos array, you could pass a null, we will handle that.
   * @return
   */
  def performFunction(coordinates: ArrayData, pointIDs: ArrayData, pos: ArrayData): Geometry = {
    val coordinatesArray = coordinates.toDoubleArray
    assert(coordinatesArray.length % 2 == 0)
    var posSeq: Seq[Int] = null
    if (pos == null) {
      posSeq = 0 until coordinatesArray.length / 2
    } else {
      posSeq = pos.toSeq(IntegerType)
      if (posSeq.max != posSeq.length - 1) {
        posSeq = posSeq.map(x => posSeq.count(y => y < x))
      }
    }
    assert(posSeq.max == posSeq.length - 1)
    val firstIndex = posSeq.indexOf(0)
    val lastIndex = posSeq.indexOf(posSeq.length - 1)
    var is_polygon = false
    if (pointIDs == null) {
      is_polygon = coordinatesArray(firstIndex * 2) == coordinatesArray(lastIndex * 2) &&
        coordinatesArray(firstIndex * 2 + 1) == coordinatesArray(lastIndex * 2 + 1)
    } else {
      val pointIdsArray = pointIDs.toLongArray
      is_polygon = pointIdsArray(firstIndex) == pointIdsArray(lastIndex)
    }
    val coords = new Array[Coordinate](posSeq.length)
    val loop = new Breaks
    for (i <- posSeq.indices) {
      loop.breakable {
        if (is_polygon) {
          if (firstIndex <= lastIndex && posSeq(i) == posSeq.length - 1) {
            coords(posSeq.length - 1) = coords(0)
            loop.break
          } else if (firstIndex > lastIndex && posSeq(i) == 0) {
            coords(0) = coords(posSeq.length - 1)
            loop.break
          }
        }
        coords(posSeq(i)) = new Coordinate(coordinatesArray(i * 2), coordinatesArray(i * 2 + 1))
      }
    }

    if (is_polygon) {
      if (coords.length == 1 || coords.length == 2) {
        geometryFactory.createPoint(coords(0))
      } else if (coords.length == 3) {
        geometryFactory.createLineString(coords.take(2))
      } else {
        geometryFactory.createPolygon(coords)
      }
    } else {
      geometryFactory.createLineString(coords)
    }
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression = copy(newChildren)


}

/** Create a 2D box from two corners defined by (x1, y1) and (x2, y2) */
case class ST_CreateBox(override val inputExpressions: Seq[Expression])
  extends AbstractCreationFunction {
  override val inputArity: Int = 4

  override def performFunction(inputs: Seq[Any]): Geometry = {
    val coordinates: Array[Double] = inputs.map(x => x.asInstanceOf[Number].doubleValue()).toArray
    geometryFactory.toGeometry(new Envelope(coordinates(0), coordinates(2), coordinates(1), coordinates(3)))
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression = copy(newChildren)


}

/**
 * Creates an n-dimensional envelope from a list of numeric values
 *
 * @param inputExpressions
 */
case class ST_CreateEnvelopeN(override val inputExpressions: Seq[Expression])
  extends AbstractCreationFunction {
  override val inputArity: Int = -1

  override def checkInputDataTypes(): TypeCheckResult = {
    if (inputExpressions.length > 0 && inputExpressions.length % 2 == 0)
      TypeCheckResult.TypeCheckSuccess
    else
      TypeCheckResult.TypeCheckFailure(s"Function $prettyName expects even number of inputs but received ${inputExpressions.length}")
  }

  override def performFunction(inputs: Seq[Any]): Geometry = {
    val coordinates: Array[Double] = inputs.map(x => x.asInstanceOf[Number].doubleValue()).toArray
    new EnvelopeND(geometryFactory, coordinates.length / 2, coordinates: _*)
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression = copy(newChildren)


}

trait AbstractCreationFunction extends Expression with CodegenFallback {
  /** Geometry factory to create geometries */
  val geometryFactory: GeometryFactory = GeometryReader.DefaultGeometryFactory

  val inputExpressions: Seq[Expression]

  val inputArity: Int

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
    val result: Geometry = performFunction(inputValues)
    GeometryDataType.setGeometryInRow(result)
  }

  def performFunction(inputs: Seq[Any]): Geometry
}