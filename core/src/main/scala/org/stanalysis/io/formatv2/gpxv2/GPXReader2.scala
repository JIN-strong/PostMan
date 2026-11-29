
package org.stanalysis.io.formatv2.gpxv2

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.types._
import org.apache.spark.sql.udt.GeometryDataType
import org.apache.spark.unsafe.types.UTF8String
import org.locationtech.jts.geom.{CoordinateXY, GeometryFactory}

import java.io.{FilterInputStream, InputStream}
import java.text.SimpleDateFormat
import java.time.OffsetDateTime
import java.time.format.DateTimeParseException
import javax.xml.stream.XMLStreamConstants._
import javax.xml.stream.{XMLInputFactory, XMLStreamException, XMLStreamReader}
import scala.util.control.NonFatal

/**
 * Reads a whole GPX file without splitting it.
 * @param in an input initialized at the beginning of the GPX file, owned by this reader
 * @param filename the source path to add to each row
 */
class GPXReader2(in: InputStream, filename: String)
  extends Iterator[InternalRow] with AutoCloseable with Logging {

  private val geometryFactory = new GeometryFactory()
  private val filenameUTF8 = UTF8String.fromString(filename)
  private var closed = false

  private val xmlReader: XMLStreamReader = try {
    val factory = XMLInputFactory.newFactory()
    factory.setProperty(XMLInputFactory.SUPPORT_DTD, false)
    factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false)
    // Some StAX providers close their input at EOF. GPXReader2 releases the owned input itself.
    factory.createXMLStreamReader(new FilterInputStream(in) {
      override def close(): Unit = ()
    })
  } catch {
    case e: XMLStreamException => fail(parseError(e))(in.close())
    case NonFatal(e) => fail(e)(in.close())
  }

  // The streaming scan stays inside gpx/trk/trkseg. Other subtrees are consumed in place.
  private var depth = 0
  private var gpxNamespace: String = _
  private var currentTrackName: UTF8String = _
  private var currentTrackNumber = -1
  private var currentTrackIndex = -1
  private var currentSegmentNumber = -1

  var nextRecord: InternalRow = prefetchNextValue

  def prefetchNextValue: InternalRow = {
    if (closed) return null
    try {
      while (xmlReader.hasNext) {
        xmlReader.next() match {
          case START_ELEMENT =>
            (depth, xmlReader.getLocalName) match {
              case (0, "gpx") =>
                gpxNamespace = xmlReader.getNamespaceURI
                depth += 1
              case _ if xmlReader.getNamespaceURI != gpxNamespace => skipElement()
              case (1, "trk") =>
                currentTrackIndex += 1
                currentTrackName = null
                currentTrackNumber = -1
                depth += 1
              case (2, "name") => currentTrackName = UTF8String.fromString(xmlReader.getElementText)
              case (2, "number") => currentTrackNumber = xmlReader.getElementText.trim.toInt
              case (2, "trkseg") =>
                currentSegmentNumber += 1
                depth += 1
              case (3, "trkpt") => return readTrkPoint()
              case _ => skipElement()
            }
          case END_ELEMENT => depth -= 1
          case DTD => throw new XMLStreamException("Document type declarations are disabled", xmlReader.getLocation)
          case _ =>
        }
      }
      close()
      null
    } catch {
      case e: XMLStreamException => fail(parseError(e))(close())
      case NonFatal(e) => fail(e)(close())
    }
  }

  /** Consume an unrecognized element and its descendants, leaving the reader on its end tag. */
  private def skipElement(): Unit = {
    var openElements = 1
    while (openElements > 0) {
      xmlReader.next() match {
        case START_ELEMENT => openElements += 1
        case END_ELEMENT => openElements -= 1
        case _ =>
      }
    }
  }

  private def readTrkPoint(): InternalRow = {
    val longitude = xmlReader.getAttributeValue(null, "lon").toDouble
    val latitude = xmlReader.getAttributeValue(null, "lat").toDouble
    var elevation: java.lang.Double = null
    var time: java.lang.Long = null
    while (xmlReader.next() != END_ELEMENT) {
      if (xmlReader.getEventType == START_ELEMENT) {
        if (xmlReader.getNamespaceURI != gpxNamespace) {
          skipElement()
        } else {
          xmlReader.getLocalName match {
            case "ele" => elevation = xmlReader.getElementText.toDouble
            case "time" => time = parseTime(xmlReader.getElementText)
            case _ => skipElement()
          }
        }
      }
    }

    InternalRow(
      GeometryDataType.setGeometryInRow(geometryFactory.createPoint(new CoordinateXY(longitude, latitude))),
      elevation,
      time,
      filenameUTF8,
      if (currentTrackIndex != -1) currentTrackIndex else null,
      if (currentTrackNumber != -1) currentTrackNumber else null,
      currentTrackName,
      if (currentSegmentNumber != -1) currentSegmentNumber else null
    )
  }

  private def parseTime(value: String): java.lang.Long = {
    try DateTimeUtils.instantToMicros(OffsetDateTime.parse(value.trim).toInstant)
    catch {
      case _: DateTimeParseException | _: ArithmeticException =>
        logWarning(s"Invalid GPX time '$value' in '$filename'; returning null")
        null
    }
  }

  private def parseError(error: XMLStreamException): RuntimeException = {
    val location = Option(error.getLocation)
      .map(l => s" at line #${l.getLineNumber} @${l.getColumnNumber}").getOrElse("")
    new RuntimeException(s"Error parsing GPX file '$filename'$location", error)
  }

  private def fail(error: Throwable)(release: => Unit): Nothing = {
    try release
    catch {
      case NonFatal(closeError) if closeError ne error => error.addSuppressed(closeError)
    }
    throw error
  }

  override def hasNext: Boolean = nextRecord != null

  override def next(): InternalRow = {
    val currentRecord = nextRecord
    nextRecord = prefetchNextValue
    currentRecord
  }

  override def close(): Unit = {
    if (!closed) {
      closed = true
      nextRecord = null
      try xmlReader.close()
      catch { case NonFatal(e) => fail(e)(in.close()) }
      in.close()
    }
  }
}

object GPXReader2 {
  // Retained for callers of the legacy accessors. GPX parsing uses java.time.
  val dateFormat1: SimpleDateFormat = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'")
  val dateFormat2: SimpleDateFormat = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.S'Z'")

  val schema: StructType = StructType(Seq(
    StructField("point", GeometryDataType), // The point location (x,y)
    StructField("elevation", DoubleType), // The elevation
    StructField("time", TimestampType), // The date-time of the point
    StructField("filename", StringType), // The source path of the file that contains the point
    StructField("trackindex", IntegerType), // The index of the track within the file
    StructField("tracknumber", IntegerType), // The track number as mentioned in the file
    StructField("trackname", StringType), // The track name as mentioned in the file
    StructField("segmentnumber", IntegerType), // The segment number based on where it appears in the file

  ))
}