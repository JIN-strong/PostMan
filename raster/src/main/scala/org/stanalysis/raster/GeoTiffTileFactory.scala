package org.stanalysis.raster

import org.stanalysis.raster.core.RasterMetadata
import org.stanalysis.raster.io.tiff.AbstractTiffTile
import org.stanalysis.raster.io.tiff.TiffConstants._

private[raster] object GeoTiffTileFactory {
  private sealed trait ComponentType
  private case object IntComponent extends ComponentType
  private case object FloatComponent extends ComponentType
  private case object DoubleComponent extends ComponentType

  def create(tileID: Int, tiffTile: AbstractTiffTile, fillValue: Int, pixelBitMask: Array[Byte],
             metadata: RasterMetadata): AbstractGeoTiffTile[_] = {
    val numBands = tiffTile.getNumSamples
    require(numBands > 0, "Unsupported GeoTIFF tile with no bands")

    val componentType = getComponentType(tiffTile, 0)
    var band = 1
    while (band < numBands) {
      require(getComponentType(tiffTile, band) == componentType,
        s"Unsupported GeoTIFF band ${band + 1}: sample format ${tiffTile.getSampleFormat(band)} with " +
          s"${tiffTile.getBitsPerSample(band)} bits per sample does not match the component type of band 1")
      band += 1
    }

    (componentType, numBands == 1) match {
      case (IntComponent, true) => new GeoTiffTileInt(tileID, tiffTile, fillValue, pixelBitMask, metadata)
      case (IntComponent, false) => new GeoTiffTileIntArray(tileID, tiffTile, fillValue, pixelBitMask, metadata)
      case (FloatComponent, true) => new GeoTiffTileFloat(tileID, tiffTile, fillValue, pixelBitMask, metadata)
      case (FloatComponent, false) => new GeoTiffTileFloatArray(tileID, tiffTile, fillValue, pixelBitMask, metadata)
      case (DoubleComponent, true) => new GeoTiffTileDouble(tileID, tiffTile, fillValue, pixelBitMask, metadata)
      case (DoubleComponent, false) => new GeoTiffTileDoubleArray(tileID, tiffTile, fillValue, pixelBitMask, metadata)
    }
  }

  private def getComponentType(tiffTile: AbstractTiffTile, band: Int): ComponentType = {
    val format = tiffTile.getSampleFormat(band)
    val bits = tiffTile.getBitsPerSample(band)
    format match {
      case SAMPLE_UNSIGNED_INT | SAMPLE_SIGNED_INT if bits > 0 && bits <= 32 => IntComponent
      case SAMPLE_IEEE_FLOAT if bits == 32 => FloatComponent
      case SAMPLE_IEEE_FLOAT if bits == 64 => DoubleComponent
      case _ => throw new IllegalArgumentException(
        s"Unsupported GeoTIFF sample format $format with $bits bits per sample in band ${band + 1}")
    }
  }
}
