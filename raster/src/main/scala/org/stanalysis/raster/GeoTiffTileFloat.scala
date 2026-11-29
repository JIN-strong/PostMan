package org.stanalysis.raster

import com.esotericsoftware.kryo.DefaultSerializer
import org.stanalysis.raster.core.RasterMetadata
import org.stanalysis.raster.io.tiff.AbstractTiffTile
import org.apache.spark.sql.types.{DataType, FloatType}

/**
 * A special class for GeoTiffTiles where each pixel has one band of float type.
 * @param tileID the ID of the tile within the tile grid
 * @param tiffTile the underlying tiff tile
 * @param fillValue the fill value in the tiff tile that marks empty pixels
 * @param metadata the metadata of the raster file
 */
@DefaultSerializer(classOf[GeoTiffTileSerializer[Any]])
class GeoTiffTileFloat(tileID: Int, tiffTile: AbstractTiffTile,
                       fillValue: Int, pixelDefined: Array[Byte], metadata: RasterMetadata)
  extends AbstractGeoTiffTile[Float](tileID, tiffTile, fillValue, pixelDefined, metadata) {

  override def getPixelValue(i: Int, j: Int): Float = tiffTile.getSampleValueAsFloat(i, j, 0)

  override def componentType: DataType = FloatType
}
