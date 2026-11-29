
package org.stanalysis.io.formatv1.function

import org.stanalysis.common.generator.{DistributionType, SpatialGeneratorBuilder}
import org.stanalysis.common.util.STOptions
import org.stanalysis.core.partitioner.{IndexHelper, SpatialPartitioner}
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.stanalysis.io.formatv1.csv.{CSVFeatureReader, CSVFeatureWriter}
import org.apache.spark.SparkContext
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * A mixin that adds additional functions to SparkContext and RDD to read and write spatial files
 */
trait ReadWriteMixin {
  /**
   * Additional functions at the context level for loading file
   *
   * @param sc the underlying spark context
   */
  implicit class ReadWriteMixinFunctions(sc: SparkContext) {

    /**
     * Read the given file name as a spatial file and use the associated options to determine how to load it
     *
     * @param filename the file name
     * @param opts     the use options that can be used to determine how to load the file
     * @return the loaded file as a [[SpatialRDD]]
     */
    def spatialFile(filename: String, opts: STOptions): SpatialRDD =
      spatialFile(filename, opts.getString(SpatialFileRDD.InputFormat), opts)

    /**
     * Reads the given file according to the given spatial format. If spatial format is not given, it auto-detects
     * the input based on the extension and then file contents (for CSV files only)
     *
     * @param filename the name of the file or directory of files
     * @return the [[SpatialRDD]] that contains the records
     */
    def spatialFile(filename: String, format: String = null, opts: STOptions = new STOptions): SpatialRDD = {
      val readOpts: STOptions = new STOptions(opts)
      if (format == null) {
        // Try to auto-detect it
        val detectedOptions = SpatialFileRDD.autodetectInputFormat(filename,
          readOpts.mergeWith(new STOptions(sc.hadoopConfiguration)))
        if (detectedOptions == null)
          throw new RuntimeException(s"Cannot autodetect the format of the file '$filename'")
        readOpts.mergeWith(detectedOptions._2)
      } else {
        readOpts.set(SpatialFileRDD.InputFormat, format)
      }
      SpatialReader.readInput(sc, readOpts, filename, readOpts.getString(SpatialFileRDD.InputFormat))
    }

    /**
     * Reads features from an Esri Shapefile(c)
     *
     * @param filename the name of the .shp file, a compressed ZIP file that contains shapefiles,
     *                 or a directory that contains shapefiles or ZIP files.
     * @return an RDD of features
     */
    def shapefile(filename: String): SpatialRDD =
      SpatialReader.readInput(sc, new STOptions(), filename, "shapefile")

    /**
     * Reads data from a Shapefile
     *
     * @param filename the name of the GeoJSON file or a directory that contains GeoJSON file
     * @return an RDD of features
     */
    def readGeojsonFile(filename: String): SpatialRDD =
      SpatialReader.readInput(sc, new STOptions(), filename, "geojson")

    /**
     * Reads points from a CSV file given the names of the columns that contain the x and y coordinates
     *
     * @param filename   the name of the file or directory that contains the data
     * @param xColumn    the name of the column that contains the x coordinate
     * @param yColumn    the name of the column that contains the y coordinate
     * @param delimiter  the field delimiter, comma by default
     * @param skipHeader whether to skip the header line or not. If either xColumn or yColumn is String, this
     *                   option will be ignored a header line will be assumed. Otherwise, it is false by default
     * @return the set of records in the file
     */
    def readCSVPoint(filename: String, xColumn: Any = 0, yColumn: Any = 1, delimiter: Char = ',',
                     skipHeader: Boolean = false): SpatialRDD = {
      val opts = new STOptions()
      opts.set(CSVFeatureReader.FieldSeparator, delimiter.toString)
      if (xColumn.isInstanceOf[String] || yColumn.isInstanceOf[String])
        opts.set(CSVFeatureReader.SkipHeader, true)
      else
        opts.set(CSVFeatureReader.SkipHeader, skipHeader)
      SpatialReader.readInput(sc, opts, filename, s"point($xColumn,$yColumn)")
    }

    /**
     * Read a CSV file with WKT-encoded geometry
     *
     * @param filename   the name of the file or directory fo the input
     * @param wktColumn  the column that includes the WKT-encoded geometry, either an Integer for the index of the
     *                   attribute or String for its name
     * @param delimiter  the field delimiter, tab by default
     * @param skipHeader whether to skip the header line or not, if wktColumn is a string, this has to be true,
     *                   if wktColumn is an Integer, this is false by default but can be overloaded
     * @return the set of features in the input file
     */
    def readWKTFile(filename: String, wktColumn: Any, delimiter: Char = '\t',
                    skipHeader: Boolean = false): SpatialRDD = {
      val opts = new STOptions()
      opts.set(CSVFeatureReader.FieldSeparator, delimiter.toString)
      if (wktColumn.isInstanceOf[String])
        opts.set(CSVFeatureReader.SkipHeader, true)
      else
        opts.set(CSVFeatureReader.SkipHeader, skipHeader)
      SpatialReader.readInput(sc, opts, filename, s"wkt($wktColumn)")
    }

    /**
     * Return a [[SpatialRDD]] of randomly generated geometries according to the given options.
     *
     * @param distribution the type of distribution {[[UniformDistribution]],
     *                     [[DiagonalDistribution]], [[GaussianDistribution]],
     *                     [[SierpinskiDistribution]], [[BitDistribution]],
     *                     [[ParcelDistribution]]}
     * @param cardinality  the number of geometries to generate
     * @param opts         additional options depending on the type of generator
     * @return an RDD with the generated geometries
     */
    def generateSpatialData(distribution: DistributionType, cardinality: Long,
                            numPartitions: Int = 0,
                            opts: STOptions = new STOptions): SpatialRDD = {
      sc.generateSpatialData
        .distribution(distribution)
        .config(opts)
        .numPartitions(numPartitions)
        .generate(cardinality)
    }

    /**
     * Returns a random spatial generator factory
     *
     * @return a factory that can be used to generate spatial data
     */
    def generateSpatialData: SpatialGeneratorBuilder = new SpatialGeneratorBuilder(sc)
  }


  /**
   * Additional functions for SpatialRDD
   *
   * @param rdd the underlying RDD
   */
  implicit class ReadWriteRDDFunctions(rdd: SpatialRDD) {
    /**
     * Save features as a shapefile
     *
     * @param filename the output filename
     */
    def saveAsShapefile(filename: String, opts: STOptions = new STOptions()): Unit =
      rdd.writeSpatialFile(filename, "shapefile", opts)

    /**
     * Save features in GeoJSON format
     *
     * @param filename the output filename
     */
    def saveAsGeoJSON(filename: String, opts: STOptions = new STOptions()): Unit =
      rdd.writeSpatialFile(filename, "geojson", opts)

    /**
     * Save features to a CSV or text-delimited file. This method should be used only for point features.
     *
     * @param filename  the name of the output file
     * @param xColumn   the index of the column that contains the x-coordinate in the output file
     * @param yColumn   the index of the column that contains the y-coordinate in the output file
     * @param delimiter the delimiter in the output file, comma by default
     * @param header    whether to write a header line, true by default
     */
    def saveAsCSVPoints(filename: String, xColumn: Int = 0, yColumn: Int = 1,
                        delimiter: Char = ',', header: Boolean = true): Unit = {
      val opts = new STOptions()
      opts.set(CSVFeatureWriter.WriteHeader, header)
      opts.set(CSVFeatureWriter.FieldSeparator, delimiter.toString)
      rdd.writeSpatialFile(filename, s"point($xColumn,$yColumn)", opts)
    }

    /**
     * Write this RDD as a spatial file with the given format and additional options
     *
     * @param filename the output file name
     * @param oformat  the output file format (short name)
     * @param opts     additional user options
     */
    def writeSpatialFile(filename: String, oformat: String, opts: STOptions = new STOptions): Unit = {
      if (rdd.partitioner.isDefined && rdd.partitioner.get.isInstanceOf[SpatialPartitioner])
        IndexHelper.saveIndex2(rdd, filename, new STOptions("oformat" -> oformat).mergeWith(opts))
      else
        SpatialWriter.saveFeatures(rdd, oformat, filename, opts)
    }

    /**
     * Save features to a CSV file where the geometry is encoded in WKT format
     *
     * @param filename  the name of the output file
     * @param wktColumn the index of the column that contains the WKT attribute
     * @param delimiter the delimiter between attributes, tab by default
     * @param header    whether to write a header line or not, true by default
     */
    def saveAsWKTFile(filename: String, wktColumn: Int, delimiter: Char = '\t', header: Boolean = true): Unit = {
      val opts = new STOptions()
      opts.set(CSVFeatureWriter.WriteHeader, header)
      opts.set(CSVFeatureWriter.FieldSeparator, delimiter.toString)
      rdd.writeSpatialFile(filename, s"wkt($wktColumn)", opts)
    }

    /**
     * Save features in KML format
     *
     * @param filename the name of the output file
     */
    def saveAsKML(filename: String): Unit =
      rdd.writeSpatialFile(filename, "kml")

    /**
     * Convert the SpatialRDD to a DataFrame where the geometry and the other attributes are represented as a row
     *
     * @param sparkSession
     * @return
     */
    def toDataFrame(sparkSession: SparkSession): DataFrame =
      SpatialReader.rddToDataFrame(sparkSession, rdd)
  }

  implicit class ReadWriteDataframeFunctions(df: DataFrame) {
    /**
     * Converts a dataframe that contains a geometry column to a SpatialRDD
     *
     * @return
     */
    def toSpatialRDD: SpatialRDD = SpatialReader.dataFrameToSpatialRDD(df)
  }


}

object ReadWriteMixin extends ReadWriteMixin