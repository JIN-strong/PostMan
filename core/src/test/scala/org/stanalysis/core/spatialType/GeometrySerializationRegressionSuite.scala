package org.stanalysis.core.spatialType

import java.io._
import java.util.concurrent.{Callable, CountDownLatch, Executors, TimeUnit}

import org.apache.spark.sql.udt.GeometryDataType
import org.locationtech.jts.geom.{CoordinateXY, Geometry, GeometryCollection, Point}
import org.scalatest.FunSuite

class GeometrySerializationRegressionSuite extends FunSuite {
  private def bytes(write: DataOutputStream => Unit): Array[Byte] = {
    val buffer = new ByteArrayOutputStream
    val stream = new DataOutputStream(buffer)
    write(stream)
    stream.close()
    buffer.toByteArray
  }

  private def decode(reader: GeometryReader, payload: Array[Byte]): Geometry =
    reader.parse(new DataInputStream(new ByteArrayInputStream(payload))).asInstanceOf[Geometry]

  private def point(srid: Int): Point =
    GeometryReader.getGeometryFactory(srid).createPoint(new CoordinateXY(1.5, -3.0))

  test("the custom empty sentinel always uses the default factory and its five-byte encoding") {
    decode(GeometryReader.DefaultInstance, GeometryDataType.serialize(point(3857)))
    val sentinelBytes = Array.fill[Byte](5)(0)
    val sentinel = decode(GeometryReader.getGeometryReader(27700), sentinelBytes)
    assert(sentinel eq EmptyGeometry.instance)
    assert(sentinel.getFactory eq GeometryReader.DefaultGeometryFactory)
    assert(GeometryDataType.serialize(sentinel).sameElements(sentinelBytes))
  }

  test("reading another record leaves an already encoded empty point in EPSG 4326") {
    val payload = GeometryDataType.serialize(GeometryReader.DefaultGeometryFactory.createPoint())
    assert(GeometryDataType.deserialize(payload).getSRID == 4326)
    assert(GeometryDataType.deserialize(GeometryDataType.serialize(point(3857))).getSRID == 3857)
    val restored = GeometryDataType.deserialize(payload)
    assert(restored.getSRID == 4326)
    assert(restored.isInstanceOf[Point] && restored.isEmpty)
  }

  test("a projected empty point carries its SRID") {
    val payload = GeometryDataType.serialize(GeometryReader.getGeometryFactory(3857).createPoint())
    val restored = decode(new GeometryReader(GeometryReader.DefaultGeometryFactory), payload)
    assert(restored.getSRID == 3857)
    assert(restored.isInstanceOf[Point] && restored.isEmpty)
  }

  test("an old empty point without an SRID uses the reader's configured factory on every read") {
    val factory = GeometryReader.getGeometryFactory(27700)
    val reader = new GeometryReader(factory)
    val legacy = bytes { out =>
      out.writeByte(0)
      out.writeInt(1)
      out.writeDouble(Double.NaN)
      out.writeDouble(Double.NaN)
    }
    assert(decode(reader, legacy).getFactory eq factory)
    assert(decode(reader, GeometryDataType.serialize(point(3857))).getSRID == 3857)
    val restored = decode(reader, legacy)
    assert(restored.getFactory eq factory)
    assert(restored.isInstanceOf[Point] && restored.isEmpty)
  }

  test("an explicit child SRID does not change the parent or an implicit sibling's SRID") {
    val nested = bytes { out =>
      out.writeByte(0)
      out.writeInt(0x20000007) // big-endian GeometryCollection with an SRID
      out.writeInt(27700)
      out.writeInt(2)
      out.writeByte(0)
      out.writeInt(0x20000001) // 2D point with its own SRID
      out.writeInt(3857)
      out.writeDouble(1.5)
      out.writeDouble(-3.0)
      out.writeByte(0)
      out.writeInt(1) // 2D point inherits the collection SRID
      out.writeDouble(3.0)
      out.writeDouble(4.0)
    }
    val restored = GeometryDataType.deserialize(nested)
    assert(restored.getGeometryN(0).getSRID == 3857)
    assert(restored.getGeometryN(1).getSRID == 27700)
    assert(restored.getSRID == 27700)

    val parent = GeometryReader.getGeometryFactory(27700)
    val original = parent.createGeometryCollection(Array[Geometry](
      point(3857), parent.createPoint(new CoordinateXY(3.0, 4.0))))
    assert(GeometryDataType.serialize(original).sameElements(nested))
  }

  test("mixed collection round trips retain distinct child SRIDs through an inherited collection") {
    val parent = GeometryReader.getGeometryFactory(27700)
    val inner = parent.createGeometryCollection(Array[Geometry](point(3857), point(27700)))
    val outer = parent.createGeometryCollection(Array[Geometry](inner, point(27700)))
    val decoded = GeometryDataType.deserialize(GeometryDataType.serialize(outer))
    assert(decoded.getGeometryN(0).getGeometryN(0).getSRID == 3857)
    assert(decoded.getGeometryN(0).getGeometryN(1).getSRID == 27700)
    assert(decoded.getGeometryN(0).getSRID == 27700)
    assert(decoded.getGeometryN(1).getSRID == 27700)
    assert(decoded.getSRID == 27700)

    // Omitting SRIDs explicitly still omits them throughout the tree.
    val withoutSRIDs = bytes(new GeometryWriter().write(outer, _, false))
    val plain = decode(GeometryReader.getGeometryReader(4326), withoutSRIDs)
    assert(plain.getSRID == 4326)
    assert(plain.getGeometryN(0).getGeometryN(0).getSRID == 4326)
  }

  private def featureRoundTrip(geom: Geometry): Geometry = {
    val buffer = new ByteArrayOutputStream
    val out = new ObjectOutputStream(buffer)
    out.writeObject(new Feature(Array[Any](geom), null))
    out.close()
    val in = new ObjectInputStream(new ByteArrayInputStream(buffer.toByteArray))
    try in.readObject().asInstanceOf[Feature].getGeometry finally in.close()
  }

  private def checkConcurrentRoundTrips(roundTrip: Geometry => Geometry): Unit = {
    val srids = Seq(4326, 3857, 27700, 32618)
    val pool = Executors.newFixedThreadPool(srids.size)
    val start = new CountDownLatch(1)
    try {
      val workers = srids.map { srid =>
        pool.submit(new Callable[Unit] {
          override def call(): Unit = {
            val factory = GeometryReader.getGeometryFactory(srid)
            val geom = factory.createGeometryCollection(Array.fill[Geometry](64)(point(srid)))
            start.await()
            for (_ <- 1 to 16) {
              val decoded = roundTrip(geom).asInstanceOf[GeometryCollection]
              assert(decoded.getSRID == srid)
              assert(decoded.getNumGeometries == 64)
              assert((0 until 64).forall(i => decoded.getGeometryN(i).getSRID == srid))
            }
          }
        })
      }
      start.countDown()
      workers.foreach(_.get(30, TimeUnit.SECONDS))
    } finally pool.shutdownNow()
  }

  test("concurrent GeometryDataType round trips keep each collection's SRID") {
    checkConcurrentRoundTrips(g => GeometryDataType.deserialize(GeometryDataType.serialize(g)))
  }

  test("concurrent Feature externalization keeps each collection's SRID") {
    checkConcurrentRoundTrips(featureRoundTrip)
  }
}
