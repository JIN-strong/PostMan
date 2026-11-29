package org.stanalysis.raster

import java.awt.geom.AffineTransform
import java.io.ByteArrayOutputStream
import java.nio.{ByteBuffer, ByteOrder}
import java.util.Random
import java.util.zip.DeflaterOutputStream

import com.esotericsoftware.kryo.Kryo
import com.esotericsoftware.kryo.io.{Input, Output}
import org.scalatest.funsuite.AnyFunSuite
import org.stanalysis.common.util.MathUtil
import org.stanalysis.raster.common.util.LZWCodec
import org.stanalysis.raster.core.RasterMetadata
import org.stanalysis.raster.io.tiff.CompressedTiffTile
import org.stanalysis.raster.io.tiff.TiffConstants._

class GeoTiffSerializationRegressionSuite extends AnyFunSuite {
  private def metadata(width: Int): RasterMetadata =
    new RasterMetadata(0, 0, width, 1, width, 1, 4326, new AffineTransform())

  private def tiffTile(width: Int, bytes: ByteBuffer, bits: Array[Int], formats: Array[Int],
                       compression: Int = COMPRESSION_NONE): CompressedTiffTile = {
    val data = if (compression == COMPRESSION_DEFLATE) {
      val compressedBytes = new ByteArrayOutputStream()
      val deflate = new DeflaterOutputStream(compressedBytes)
      try deflate.write(bytes.array()) finally deflate.close()
      compressedBytes.toByteArray
    } else {
      bytes.array()
    }
    new CompressedTiffTile(Array(data), compression, 1, bits, formats, bits.sum,
      0, 0, width - 1, 0, ChunkyFormat, bytes.order() == ByteOrder.LITTLE_ENDIAN)
  }

  private def roundTrip(tile: AbstractGeoTiffTile[_]): AbstractGeoTiffTile[_] = {
    val kryo = new Kryo()
    val output = new Output(128, -1)
    kryo.writeClassAndObject(output, tile)
    val input = new Input(output.toBytes)
    kryo.readClassAndObject(input).asInstanceOf[AbstractGeoTiffTile[_]]
  }

  test("Kryo preserves scalar Double pixels and tile type in a compressed tile") {
    val bytes = ByteBuffer.allocate(32).order(ByteOrder.LITTLE_ENDIAN)
      .putDouble(12.125).putDouble(-0.0625).putDouble(Double.NaN).putDouble(1.0000000000000002)
    val tile = new GeoTiffTileDouble(0, tiffTile(4, bytes, Array(64), Array(SAMPLE_IEEE_FLOAT), COMPRESSION_DEFLATE),
      Int.MinValue, null, metadata(4))

    val restored = roundTrip(tile)

    assert(restored.getPixelValue(0, 0) == 12.125)
    assert(restored.isInstanceOf[GeoTiffTileDouble])
    val typed = restored.asInstanceOf[GeoTiffTileDouble]
    assert(typed.getPixelValue(1, 0) == -0.0625)
    assert(typed.getPixelValue(2, 0).isNaN)
    assert(typed.getPixelValue(3, 0) == 1.0000000000000002)
  }

  test("Kryo preserves multiband Double pixels and tile type") {
    val bytes = ByteBuffer.allocate(24).putDouble(12.125).putDouble(-0.0625).putDouble(Double.NaN)
    val tile = new GeoTiffTileDoubleArray(0,
      tiffTile(1, bytes, Array(64, 64, 64), Array.fill(3)(SAMPLE_IEEE_FLOAT)), Int.MinValue, null, metadata(1))

    val restored = roundTrip(tile)

    assert(restored.isInstanceOf[GeoTiffTileDoubleArray])
    val pixel = restored.asInstanceOf[GeoTiffTileDoubleArray].getPixelValue(0, 0)
    assert(pixel.take(2).sameElements(Array(12.125, -0.0625)))
    assert(pixel(2).isNaN)
  }

  test("Kryo preserves scalar Float pixels and tile type") {
    val bytes = ByteBuffer.allocate(12).putFloat(12.125f).putFloat(-0.0625f).putFloat(Float.NaN)
    val tile = new GeoTiffTileFloat(0, tiffTile(3, bytes, Array(32), Array(SAMPLE_IEEE_FLOAT)),
      Int.MinValue, null, metadata(3))

    val restored = roundTrip(tile)

    assert(restored.isInstanceOf[GeoTiffTileFloat])
    val typed = restored.asInstanceOf[GeoTiffTileFloat]
    assert(typed.getPixelValue(0, 0) == 12.125f)
    assert(typed.getPixelValue(1, 0) == -0.0625f)
    assert(typed.getPixelValue(2, 0).isNaN)
  }

  test("Kryo preserves multiband Float pixels and tile type") {
    val bytes = ByteBuffer.allocate(12).putFloat(12.125f).putFloat(-0.0625f).putFloat(Float.NaN)
    val tile = new GeoTiffTileFloatArray(0,
      tiffTile(1, bytes, Array(32, 32, 32), Array.fill(3)(SAMPLE_IEEE_FLOAT)), Int.MinValue, null, metadata(1))

    val restored = roundTrip(tile)

    assert(restored.isInstanceOf[GeoTiffTileFloatArray])
    val pixel = restored.asInstanceOf[GeoTiffTileFloatArray].getPixelValue(0, 0)
    assert(pixel.take(2).sameElements(Array(12.125f, -0.0625f)))
    assert(pixel(2).isNaN)
  }

  test("Kryo preserves scalar Int pixels, tile type, and mask") {
    val bytes = ByteBuffer.allocate(4).putShort(-42).putShort(127)
    val tile = new GeoTiffTileInt(0, tiffTile(2, bytes, Array(16), Array(SAMPLE_SIGNED_INT)),
      Int.MinValue, Array(0x40.toByte), metadata(2))

    val restored = roundTrip(tile)

    assert(restored.isInstanceOf[GeoTiffTileInt])
    val typed = restored.asInstanceOf[GeoTiffTileInt]
    assert(typed.getPixelValue(0, 0) == -42)
    assert(typed.getPixelValue(1, 0) == 127)
    assert(typed.isEmpty(0, 0))
    assert(typed.isDefined(1, 0))
    assert(typed.rasterMetadata == tile.rasterMetadata)
  }

  test("Kryo preserves multiband Int pixels and tile type") {
    val bytes = ByteBuffer.allocate(3).put(12.toByte).put(127.toByte).put(255.toByte)
    val tile = new GeoTiffTileIntArray(0,
      tiffTile(1, bytes, Array(8, 8, 8), Array.fill(3)(SAMPLE_UNSIGNED_INT)), Int.MinValue, null, metadata(1))

    val restored = roundTrip(tile)

    assert(restored.isInstanceOf[GeoTiffTileIntArray])
    assert(restored.asInstanceOf[GeoTiffTileIntArray].getPixelValue(0, 0).sameElements(Array(12, 127, 255)))
  }

  test("Kryo rejects an undefined sample format with a descriptive error") {
    val tiff = tiffTile(1, ByteBuffer.allocate(2), Array(16), Array(SAMPLE_UNDEFINED))
    val tile = new GeoTiffTileInt(0, tiff, Int.MinValue, null, metadata(1))

    val error = intercept[IllegalArgumentException](roundTrip(tile))

    assert(error.getMessage.contains("sample format 4"))
    assert(error.getMessage.contains("16 bits per sample"))
  }

  test("Kryo rejects a floating point sample with an unsupported bit width") {
    val tiff = tiffTile(1, ByteBuffer.allocate(2), Array(16), Array(SAMPLE_IEEE_FLOAT))
    val tile = new GeoTiffTileFloat(0, tiff, Int.MinValue, null, metadata(1))

    val error = intercept[IllegalArgumentException](roundTrip(tile))

    assert(error.getMessage.contains("sample format 3"))
    assert(error.getMessage.contains("16 bits per sample"))
  }

  test("Kryo rejects bands with incompatible component types") {
    val tiff = tiffTile(1, ByteBuffer.allocate(12), Array(32, 64), Array.fill(2)(SAMPLE_IEEE_FLOAT))
    val tile = new GeoTiffTileFloatArray(0, tiff, Int.MinValue, null, metadata(1))

    val error = intercept[IllegalArgumentException](roundTrip(tile))

    assert(error.getMessage.contains("band 2"))
    assert(error.getMessage.contains("64 bits per sample"))
  }

  test("LZW encodes an empty input as only the clear and end codes") {
    val encoded = LZWCodec.encode(Array.emptyByteArray)

    assert(encoded.sameElements(Array(0x80.toByte, 0x40.toByte, 0x40.toByte)))
    assert(LZWCodec.decode(encoded, 0, false).isEmpty)
  }

  test("LZW preserves a single high-bit byte") {
    val input = Array(0xfe.toByte)

    assert(LZWCodec.decode(LZWCodec.encode(input), input.length, false).sameElements(input))
  }

  test("LZW preserves all byte values across the first code-width change") {
    val input = Array.tabulate(256)(_.toByte)

    assert(LZWCodec.decode(LZWCodec.encode(input), input.length, false).sameElements(input))
  }

  // Alternate a group number with 240 values to give each adjacent pair a unique dictionary entry.
  private val distinctPairs = Array.tabulate(1789) { index =>
    val pairIndex = index / 2
    if (index % 2 == 0) (pairIndex / 240).toByte else (16 + pairIndex % 240).toByte
  }

  // The repeated pair at the end is encoded as dictionary code 258 just before the width increases.
  Seq(
    (Array.tabulate(253)(_.toByte) ++ Array[Byte](0, 1), 2295, 10, 289),
    (distinctPairs.take(765) ++ Array[Byte](0, 16), 7415, 11, 929),
    (distinctPairs ++ Array[Byte](0, 16), 18679, 12, 2337)
  ).foreach { case (input, endOffset, endWidth, encodedLength) =>
    test(s"LZW writes a $endWidth-bit end code after a final dictionary reference") {
      val encoded = LZWCodec.encode(input)

      assert(encoded.length == encodedLength)
      assert(MathUtil.getBits(encoded, endOffset, endWidth) == 257)
      val paddingOffset = endOffset + endWidth
      assert(MathUtil.getBits(encoded, paddingOffset, encoded.length * 8 - paddingOffset) == 0)
    }
  }

  test("LZW preserves input across dictionary resets") {
    val input = new Array[Byte](16384)
    new Random(0).nextBytes(input)

    assert(LZWCodec.decode(LZWCodec.encode(input), input.length, false).sameElements(input))
  }
}
