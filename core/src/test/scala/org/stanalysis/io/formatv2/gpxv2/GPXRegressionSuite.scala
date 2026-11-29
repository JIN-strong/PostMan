package org.stanalysis.io.formatv2.gpxv2

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.st_analysis.utils.SpatialTest
import org.scalatest.FunSuite

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path => NioPath}
import java.time.Instant
import java.util.TimeZone
import javax.xml.stream.XMLStreamException

class GPXRegressionSuite extends FunSuite with SpatialTest {
  private val elevationField = GPXReader2.schema.fieldIndex("elevation")
  private val timeField = GPXReader2.schema.fieldIndex("time")
  private val trackIndexField = GPXReader2.schema.fieldIndex("trackindex")
  private val trackNumberField = GPXReader2.schema.fieldIndex("tracknumber")
  private val trackNameField = GPXReader2.schema.fieldIndex("trackname")
  private val segmentNumberField = GPXReader2.schema.fieldIndex("segmentnumber")

  private def point(children: String): String = s"""<trkpt lat="2" lon="1">$children</trkpt>"""

  private def gpx(points: String): String = s"<gpx><trk><trkseg>$points</trkseg></trk></gpx>"

  private def rows(xml: String): List[InternalRow] = {
    val reader = new GPXReader2(new ByteArrayInputStream(xml.getBytes(UTF_8)), "sample.gpx")
    try reader.toList finally reader.close()
  }

  private def write(path: NioPath, contents: String): NioPath = {
    Files.createDirectories(path.getParent)
    Files.write(path, contents.getBytes(UTF_8))
  }

  test("compact and formatted XML retain the same elevation and timestamp") {
    val compact = rows(gpx(point("<ele>188.92</ele><time>1970-01-01T00:00:01Z</time>"))).head
    assert(compact.getDouble(elevationField) == 188.92)
    assert(!compact.isNullAt(timeField), "compact XML lost the time after elevation")
    val formatted = rows(gpx(point("\n<ele>188.92</ele>\n<time>1970-01-01T00:00:01Z</time>\n"))).head
    assert(formatted.getDouble(elevationField) == compact.getDouble(elevationField))
    assert(compact.getLong(timeField) == 1000000L)
    assert(formatted.getLong(timeField) == compact.getLong(timeField))
  }

  test("timestamps use epoch microseconds with offsets, fractions and pre-epoch instants") {
    val defaultZone = TimeZone.getDefault
    try {
      TimeZone.setDefault(TimeZone.getTimeZone("Pacific/Honolulu"))
      val timestamps = rows(gpx(
        point("\n<time>1970-01-01T00:00:00.123456789Z</time>\n") +
          point("\n<time>1970-01-01T01:30:00.123456+01:30</time>\n") +
          point("\n<time>1969-12-31T23:59:59.999999999Z</time>\n")))
      assert(timestamps.map(_.getLong(timeField)) == List(123456L, 123456L, -1L))
    } finally TimeZone.setDefault(defaultZone)
  }

  test("missing and invalid times produce null without losing points") {
    val timestamps = rows(gpx(
      point("<ele>12.5</ele>") +
        point("\n<time>invalid-time</time>\n") +
        point("\n<time>1970-01-01T00:00:00</time>\n") +
        point("\n<time>1970-02-30T00:00:00Z</time>\n")))
    assert(timestamps.size == 4)
    assert(timestamps.forall(_.isNullAt(timeField)))
  }

  test("track metadata resets and the segment index continues across tracks") {
    val tracks = rows(
      "<gpx><trk><name>First</name><number>7</number>" +
        s"<trkseg>${point("")}</trkseg><trkseg>${point("")}</trkseg></trk>" +
        s"<trk><trkseg>${point("")}</trkseg></trk>" +
        s"<trk><number>3</number><trkseg>${point("")}</trkseg></trk></gpx>")
    assert(tracks.map(_.getInt(trackIndexField)) == List(0, 0, 1, 2))
    assert(tracks.map(_.getInt(segmentNumberField)) == List(0, 1, 2, 3))
    assert(tracks.take(2).forall(_.getString(trackNameField) == "First"))
    assert(tracks.take(2).forall(_.getInt(trackNumberField) == 7))
    assert(tracks(2).isNullAt(trackNameField))
    assert(tracks(2).isNullAt(trackNumberField))
    assert(tracks(3).isNullAt(trackNameField))
    assert(tracks(3).getInt(trackNumberField) == 3)
  }

  test("nested extensions cannot overwrite metadata or consume point fields") {
    val extensions = rows(
      """<gpx xmlns="http://www.topografix.com/GPX/1/1" xmlns:v="urn:vendor">
        |  <metadata><name>File name</name><number>5</number></metadata>
        |  <trk><name>Real track</name><number>2</number>
        |    <v:name>Foreign name</v:name>
        |    <extensions><name>False track</name><number>3</number><trkseg/></extensions>
        |    <trkseg><trkpt lat="2" lon="1">
        |      <extensions><v:point><ele>900</ele><time>1970-01-01T00:01:00Z</time></v:point></extensions>
        |      <ele>-1</ele><time>1970-01-01T00:00:02Z</time>
        |    </trkpt></trkseg>
        |  </trk>
        |  <trk><trkseg><trkpt lat="4" lon="3"/></trkseg></trk>
        |</gpx>""".stripMargin)
    assert(extensions.size == 2)
    val first = extensions.head
    assert(first.getString(trackNameField) == "Real track")
    assert(first.getInt(trackNumberField) == 2)
    assert(first.getInt(segmentNumberField) == 0)
    assert(first.getDouble(elevationField) == -1.0)
    assert(first.getLong(timeField) == 2000000L)
    assert(extensions(1).getInt(segmentNumberField) == 1)
  }

  test("Spark DataFrame select(time) decodes the Catalyst timestamp") {
    val file = write(scratchDir.toPath.resolve("timed.gpx"),
      gpx(point("\n<ele>3</ele>\n<time>1970-01-01T00:00:00.123456Z</time>\n")))
    val times = sparkSession.read.format("gpx").load(file.toString).select("time").collect()
    assert(times.length == 1)
    assert(times.head.getTimestamp(0).toInstant == Instant.parse("1970-01-01T00:00:00.123456Z"))
  }

  test("Spark source retains separate full paths for equal basenames") {
    val first = write(scratchDir.toPath.resolve("first/track.gpx"), gpx(point("")))
    val second = write(scratchDir.toPath.resolve("second/track.gpx"), gpx(point("")))
    val spark = sparkSession
    val paths = spark.read.format("gpx").load(first.toString, second.toString).select("filename")
      .collect().map(_.getString(0)).toSet
    val localFS = new Path(first.toString).getFileSystem(spark.sparkContext.hadoopConfiguration)
    val expected = Set(first, second).map(p => localFS.makeQualified(new Path(p.toString)).toString)
    assert(paths == expected)
  }

  private class TrackingInput(xml: String) extends ByteArrayInputStream(xml.getBytes(UTF_8)) {
    var closeCount = 0

    override def close(): Unit = {
      closeCount += 1
      super.close()
    }
  }

  test("the owned input closes on exhaustion and explicit early close") {
    val exhausted = new TrackingInput(gpx(point("")))
    val completeReader = new GPXReader2(exhausted, "exhausted.gpx")
    try {
      assert(completeReader.toList.size == 1)
      assert(exhausted.closeCount == 1)
    } finally completeReader.close()
    assert(exhausted.closeCount == 1)

    val partial = new TrackingInput(gpx(point("") + point("")))
    val partialReader = new GPXReader2(partial, "partial.gpx")
    assert(partialReader.hasNext)
    partialReader.close()
    partialReader.close()
    assert(!partialReader.hasNext)
    assert(partial.closeCount == 1)
  }

  test("the owned input closes if XML fails during initial or later prefetch") {
    val invalidStart = new TrackingInput("<gpx><trk></gpx>")
    val initialError = intercept[RuntimeException] { new GPXReader2(invalidStart, "initial.gpx") }
    assert(initialError.getCause.isInstanceOf[XMLStreamException])
    assert(invalidStart.closeCount == 1)

    val invalidTail = new TrackingInput(s"<gpx><trk><trkseg>${point("")}</trk></gpx>")
    val reader = new GPXReader2(invalidTail, "tail.gpx")
    try {
      val laterError = intercept[RuntimeException] { reader.next() }
      assert(laterError.getCause.isInstanceOf[XMLStreamException])
      assert(invalidTail.closeCount == 1)
    } finally reader.close()
    assert(invalidTail.closeCount == 1)

    val invalidPoint = new TrackingInput("""<gpx><trk><trkseg><trkpt lat="2" lon="bad"/></trkseg></trk></gpx>""")
    intercept[NumberFormatException] { new GPXReader2(invalidPoint, "point.gpx") }
    assert(invalidPoint.closeCount == 1)
  }

  test("DTDs and external entities are rejected and the owned input closes") {
    val entity = write(scratchDir.toPath.resolve("entity.txt"), "External track name")
    val xml = s"""<!DOCTYPE gpx [<!ENTITY external SYSTEM "${entity.toUri}">]>
                 |<gpx><trk><name>&external;</name><trkseg>${point("")}</trkseg></trk></gpx>""".stripMargin
    val input = new TrackingInput(xml)
    intercept[RuntimeException] { new GPXReader2(input, "external.gpx") }
    assert(input.closeCount == 1)

    intercept[RuntimeException] { rows("<!DOCTYPE gpx><gpx/>") }
  }
}
