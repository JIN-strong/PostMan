package org.stanalysis.operations.analyst.trajectory

import java.math.{BigDecimal => JBigDecimal, MathContext}

import org.stanalysis.common.util.OperationParam
import org.stanalysis.core.spatialType.{Feature, IFeature}
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.apache.log4j.LogManager
import org.apache.spark.sql.types.{DoubleType, StringType, StructField, StructType}
import org.locationtech.jts.geom.{Geometry, LineString}


object ODAnalyst {
  val log = LogManager.getLogger(getClass)
  @OperationParam(
    description = "ODAnalyst StatisticalType",
    required = false,
    defaultValue = "MAX,MIN,SUM,RECORDCOUNT,AVERAGE,VARIANCE,STDDEVIATION"
  )
  val statisticalType = "ODAnalyst.statisticalType"

  /**
   * @param dataset input trajectory dataset
   * @param range allowed origin and destination regions
   * @param needAttributes attributes to aggregate
   * @param statisticTypes requested statistics
   * @return OD statistics grouped by statistic type and attribute
   */
  def odAnalyst(dataset: SpatialRDD, range: (Geometry, Geometry), needAttributes: Array[String], statisticTypes: Array[ODAnalystStatisticalType.Value]): ODAnalystResult = {
    val empty = Array.fill(needAttributes.length)(new AttributeStats)
    val stats = if (needAttributes.isEmpty || statisticTypes.isEmpty) empty else {
      val filtered = dataset.filter(_.getGeometry match {
        case line: LineString if !line.isEmpty =>
          range._1.contains(line.getStartPoint) && range._2.contains(line.getEndPoint)
        case _ => false
      })
      filtered.aggregate(empty)(
        (states, feature) => {
          var i = 0
          while (i < states.length) {
            val name = needAttributes(i)
            feature.getAs[Any](name) match {
              case null =>
              case n: Number => states(i).add(n.doubleValue())
              case s: String =>
                try states(i).add(s.toDouble)
                catch {
                  case e: NumberFormatException =>
                    throw new IllegalArgumentException(s"Non-numeric value for OD attribute '$name': $s", e)
                }
              case other => throw new IllegalArgumentException(s"Non-numeric value for OD attribute '$name': $other")
            }
            i += 1
          }
          states
        },
        (left, right) => {
          left.indices.foreach(i => left(i).merge(right(i)))
          left
        })
    }
    ODAnalystResult(range, needAttributes, statisticTypes, statisticTypes.map(stat => stats.map(_.value(stat))))
  }

  def calculate(list: Array[Double], operationType: ODAnalystStatisticalType.Value): Double = {
    val stats = new AttributeStats
    list.foreach(stats.add)
    stats.value(operationType)
  }

  // In either unit system |x| <= 2^448. Even 2^63 squared differences fit in a Double M2.
  private val LargeMagnitude = Math.scalb(1.0, 448)
  private val LargeScale = 1024 - 448

  private class AttributeStats extends Serializable {
    private var count = 0L
    private var min = Double.PositiveInfinity
    private var max = Double.NegativeInfinity
    private var sum = 0.0
    private var wideSum: JBigDecimal = null
    // Center each partition on its first value so small changes in the mean retain precision.
    private var scale = 0
    private var origin = 0.0
    private var meanOffset = 0.0
    private var m2 = 0.0

    private def useLargeUnits(): Unit = {
      scale = LargeScale
      origin = Math.scalb(origin, -scale)
      meanOffset = Math.scalb(meanOffset, -scale)
      m2 = Math.scalb(m2, -2 * scale)
      if (java.lang.Double.isFinite(sum)) wideSum = new JBigDecimal(sum)
    }

    // Only large-magnitude fields need a sum that can exceed Double range and later cancel.
    private def addSum(value: Double, wideValue: JBigDecimal = null): Unit = {
      if (wideSum == null) sum += value
      else if (wideValue != null) wideSum = wideSum.add(wideValue)
      else if (java.lang.Double.isFinite(value)) wideSum = wideSum.add(new JBigDecimal(value))
      else {
        wideSum = null
        sum = value
      }
    }

    def add(value: Double): Unit = {
      if (scale == 0 && math.abs(value) > LargeMagnitude && java.lang.Double.isFinite(value)) useLargeUnits()
      val scaled = if (scale == 0) value else Math.scalb(value, -scale)
      if (count == 0) origin = scaled
      count += 1
      min = math.min(min, value)
      max = math.max(max, value)
      addSum(value)
      val centered = scaled - origin
      val delta = centered - meanOffset
      meanOffset += delta / count
      m2 += delta * (centered - meanOffset)
    }

    def merge(other: AttributeStats): Unit = {
      if (other.count == 0) return
      if (other.scale > scale) useLargeUnits()
      val shift = other.scale - scale
      val otherOrigin = Math.scalb(other.origin, shift)
      val otherOffset = Math.scalb(other.meanOffset, shift)
      val otherM2 = Math.scalb(other.m2, 2 * shift)
      if (count == 0) {
        origin = otherOrigin
        meanOffset = otherOffset
        m2 = otherM2
      } else {
        val total = count + other.count
        val delta = (otherOrigin - origin) + (otherOffset - meanOffset)
        val weight = other.count.toDouble / total
        meanOffset += delta * weight
        m2 += otherM2 + delta * delta * (count * weight)
      }
      count += other.count
      addSum(other.sum, other.wideSum)
      min = math.min(min, other.min)
      max = math.max(max, other.max)
    }

    def value(stat: ODAnalystStatisticalType.Value): Double = stat match {
      case ODAnalystStatisticalType.RECORDCOUNT => count.toDouble
      case ODAnalystStatisticalType.SUM => if (wideSum == null) sum else wideSum.doubleValue()
      case _ if count == 0 => Double.NaN
      case ODAnalystStatisticalType.MIN => min
      case ODAnalystStatisticalType.MAX => max
      case ODAnalystStatisticalType.AVERAGE =>
        if (wideSum != null) wideSum.divide(JBigDecimal.valueOf(count), MathContext.DECIMAL128).doubleValue()
        else if (meanOffset.isNaN) sum / count else origin + meanOffset
      case ODAnalystStatisticalType.VARIANCE => Math.scalb(m2 / count, 2 * scale)
      case ODAnalystStatisticalType.STDDEVIATION => Math.scalb(math.sqrt(m2 / count), scale)
      case _ => throw new IllegalArgumentException(s"Unsupported statisticTypes type: $stat")
    }
  }

}

case class ODAnalystResult(range: (Geometry, Geometry), needAttributes: Array[String], statisticTypes: Array[ODAnalystStatisticalType.Value], resultValues: Array[Array[Double]]) {
  lazy val statisticsData: Array[(ODAnalystStatisticalType.Value, Array[Double])] = statisticTypes.zip(resultValues)

  override def toString: String = {
    val x = statisticsData.map(statData => {
      val statType = statData._1
      val statValues = statData._2
      needAttributes.map(needAttr => {
        s"${needAttr}_${statType.toString}: ${statValues(needAttributes.indexOf(needAttr))}"
      }).mkString("; ")
    }).mkString("; ")
    s"ODAnalystResult: Start and End: {${range._1.toString} -> ${range._2.toString}}, $x"
  }

  def toIFeature: IFeature = {
    val statFields: Array[StructField] = new Array[StructField](needAttributes.size * statisticTypes.size + 1)
    val statValues: Array[Any] = new Array[Any](needAttributes.size * statisticTypes.size + 1)
    statFields(0) = StructField("Start and End", StringType)
    statValues(0) = range.toString
    var index = 1
    statisticsData.foreach { case (statType, values) =>
      needAttributes.indices.foreach { i =>
        statFields(index) = StructField(s"${needAttributes(i)}_$statType", DoubleType)
        statValues(index) = values(i)
        index += 1
      }
    }
    new Feature(statValues, StructType(statFields))
  }
}

object ODAnalystStatisticalType extends Enumeration {
  val MAX, MIN, SUM, RECORDCOUNT, AVERAGE, VARIANCE, STDDEVIATION = Value
}
