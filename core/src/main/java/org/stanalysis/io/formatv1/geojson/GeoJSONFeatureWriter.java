
package org.stanalysis.io.formatv1.geojson;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.util.DefaultPrettyPrinter;
import org.stanalysis.common.util.OperationParam;
import org.stanalysis.core.spatialType.EnvelopeND;
import org.stanalysis.core.spatialType.EnvelopeNDLite;
import org.stanalysis.core.spatialType.IFeature;
import org.stanalysis.core.spatialType.PointND;
import org.stanalysis.io.formatv1.function.FeatureWriter;
import org.stanalysis.io.formatv1.function.MultipartFeatureWriter;
import org.apache.hadoop.conf.Configuration;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.locationtech.jts.geom.*;
import scala.Tuple2;
import scala.collection.Iterator;
import scala.collection.Map;

import java.io.IOException;
import java.io.OutputStream;

/**
 * Writes {@link IFeature} values in GeoJSON format as explained in
 * <a href="https://geojson.org/">https://geojson.org/</a> and
 * <a href="http://wiki.geojson.org/">http://wiki.geojson.org/</a>.
 * The output is a file with one object that contains an attribute "FeatureCollection" that has all the
 * features in an array as separate objects.
 */
@FeatureWriter.Metadata(extension = ".geojson", shortName = "geojson")
public class GeoJSONFeatureWriter extends MultipartFeatureWriter {

  /**Whether to print the output using the pretty printer or not*/
  @OperationParam(
      description = "Set this flag to true to use the pretty printer",
      showInUsage = false,
      defaultValue = "true"
  )
  public static final String UsePrettyPrinter = "GeoJSONFeatureWriter.UsePrettyPrinter";

  /**Whether to print the output using the pretty printer or not*/
  @OperationParam(
      description = "Set this flag to true to write one feature per line without a header",
      showInUsage = false,
      defaultValue = "false"
  )
  public static final String OneFeaturePerLine = "GeoJSONFeatureWriter.OneFeaturePerLine";

  /**Always include a properties element even if there are no properties*/
  @OperationParam(
      description = "Always include a properties element even if there are no properties",
      showInUsage = false,
      defaultValue = "false"
  )
  public static final String AlwaysIncludeProperties = "GeoJSONFeatureWriter.AlwaysIncludeProperties";

  /**Direct stream to the output*/
  protected OutputStream out;

  /**Use pretty printer to format the output GeoJSON file*/
  private boolean prettyPrinter;

  /**Print each feature in a separate line*/
  private boolean featurePerLine;

  /**Always include a properties element even if the feature has no attributes*/
  private boolean alwaysIncludeProperties;

  EnvelopeNDLite bbox = null;

  public void setBbox(EnvelopeNDLite bbox) {
    this.bbox = bbox;
  }

  @Override
  public void initialize(OutputStream out, Configuration conf) throws IOException {
    super.initialize(out, conf);
    this.out = out;
    this.featurePerLine = conf.getBoolean(OneFeaturePerLine, false);
    // Pretty printing is automatically disabled for single feature per line
    this.prettyPrinter = !this.featurePerLine && conf.getBoolean(UsePrettyPrinter, true);
    this.alwaysIncludeProperties = conf.getBoolean(AlwaysIncludeProperties, false);
  }

  private JsonGenerator getJsonGenerator() throws IOException {
    JsonGenerator generator = new JsonFactory().createGenerator(out);
    if (prettyPrinter)
      generator.setPrettyPrinter(new DefaultPrettyPrinter());
    return generator;
  }

  @Override
  protected boolean isCompressible() {
    return true;
  }

  /**
   * Writes the header of the GeoJSON file before any features are written
   * @param jsonGenerator the JSON generator that writes the output
   * @throws IOException if an error happens while writing the outpput
   */
  protected void writeHeader(JsonGenerator jsonGenerator) throws IOException {
    jsonGenerator.writeStartObject();
    jsonGenerator.writeStringField("type", "FeatureCollection");
    if(bbox!=null){
      jsonGenerator.writeFieldName("bbox");
      jsonGenerator.writeStartArray();
      jsonGenerator.writeNumber(bbox.getMinCoord(0));
      jsonGenerator.writeNumber(bbox.getMinCoord(1));
      jsonGenerator.writeNumber(bbox.getMaxCoord(0));
      jsonGenerator.writeNumber(bbox.getMaxCoord(1));
      jsonGenerator.writeEndArray();
    }
    jsonGenerator.writeFieldName("features");
    jsonGenerator.writeStartArray();
  }

  @Override
  public void writeFirst(IFeature feature) throws IOException {
    JsonGenerator miniGenerator = getJsonGenerator();
    if (!this.featurePerLine)
      writeHeader(miniGenerator);
    writeFeature(miniGenerator, feature, alwaysIncludeProperties);
    miniGenerator.flush();
    if (!this.featurePerLine)
      out.write(',');
    out.write('\n');
  }

  @Override
  public void writeMiddle(IFeature f) throws IOException {
    JsonGenerator miniGenerator = getJsonGenerator();
    writeFeature(miniGenerator, f, alwaysIncludeProperties);
    miniGenerator.flush();
    if (!this.featurePerLine)
      out.write(',');
    out.write('\n');
  }

  @Override
  public void writeLast(IFeature feature) throws IOException {
    JsonGenerator miniGenerator = getJsonGenerator();
    writeFeature(miniGenerator, feature, alwaysIncludeProperties);
    miniGenerator.flush();
    if (!this.featurePerLine) {
      // The following two lines would only work when the entire GeoJSON is written to a single file
      // However, they would fail when writing a multipart file in compatibility mode where the last file
      // only includes the footer not the header
      // Close the array of features
      //miniGenerator.writeEndArray();
      // Close the main object
      //miniGenerator.writeEndObject();
      out.write(']');
      out.write('}');
    }
  }

  @Override
  public void writeFirstLast(IFeature feature) throws IOException {
    JsonGenerator miniGenerator = getJsonGenerator();
    if (!this.featurePerLine)
      writeHeader(miniGenerator);
    writeFeature(miniGenerator, feature, alwaysIncludeProperties);
    if (!this.featurePerLine) {
      // Close the array of features
      miniGenerator.writeEndArray();
      // Close the main object
      miniGenerator.writeEndObject();
    }
    miniGenerator.flush();
  }

  public static void writeFeature(JsonGenerator jsonGenerator, IFeature feature, boolean alwaysIncludeProperties) {
    try {
      jsonGenerator.writeStartObject();
      jsonGenerator.writeStringField("type", "Feature");
      if (feature.length() > 1 || alwaysIncludeProperties) {
        jsonGenerator.writeFieldName("properties");
        jsonGenerator.writeStartObject();
        for (int iAttr : feature.iNonGeomJ()) {
          Object value = feature.get(iAttr);
          if (value != null) {
            String name = feature.getName(iAttr);
            if (name == null || name.length() == 0)
              name = String.format("attr%d", iAttr);
            DataType type = feature.getDataType(iAttr);

            if (type == DataTypes.IntegerType)
              jsonGenerator.writeNumberField(name, (Integer) value);
            else if (type == DataTypes.LongType) jsonGenerator.writeNumberField(name, (Long) value);
            else if (type == DataTypes.DoubleType) jsonGenerator.writeNumberField(name, (Double) value);
            else if (type == DataTypes.BooleanType) jsonGenerator.writeBooleanField(name, (Boolean) value);
            else if (type == DataTypes.TimestampType || type == DataTypes.StringType)
              jsonGenerator.writeStringField(name, value.toString());
            else if (type.equals(DataTypes.createMapType(DataTypes.StringType, DataTypes.StringType))) {
              jsonGenerator.writeFieldName(name);
              jsonGenerator.writeStartObject();
              // Convert Object to scala.collection.Map
              Iterator<Tuple2> iterator = ((Map) value).iterator();
              while (iterator.hasNext()) {
                Tuple2 tuple2 = iterator.next();
                jsonGenerator.writeStringField(tuple2._1.toString(), tuple2._2.toString());
              }
              jsonGenerator.writeEndObject();
            }
            else if (type.equals(DataTypes.createArrayType(DataTypes.StringType))) {
              jsonGenerator.writeFieldName(name);
              jsonGenerator.writeStartArray();
              java.util.List<String> strs = feature.getList(iAttr);
              for (String str : strs) {
                jsonGenerator.writeString(str);
              }
              jsonGenerator.writeEndArray();
            } else
              jsonGenerator.writeStringField(name, value.toString());
          }
        }

        jsonGenerator.writeEndObject();
      }
      // Write the geometry
      Geometry geom = feature.getGeometry();
      if (geom != null && !geom.isEmpty()) {
        jsonGenerator.writeFieldName("geometry");
        writeGeometryValue(jsonGenerator, geom);
      }
      jsonGenerator.writeEndObject();
    } catch (Exception e) {
      throw new RuntimeException(String.format("Error writing the feature '%s'", feature.toString()), e);
    }
  }

  /**
   * Writes a single geometry value in GeoJSON format using the given JSON generator (writer).
   *
   * @param jsonGenerator the JSON generator to write the output
   * @param geom the geometry to write in GeoJSON
   * @throws IOException if an error happens while writing the output
   * @see <a href="http://wiki.geojson.org/GeoJSON_draft_version_6">http://wiki.geojson.org/GeoJSON_draft_version_6</a>
   */
  public static void writeGeometryValue(JsonGenerator jsonGenerator, Geometry geom) throws IOException {
    jsonGenerator.writeStartObject();
    // Write field type
    String strType = null;
    switch (geom.getGeometryType()) {
      case "Point": strType = "Point"; break;
      case "LineString": strType = "LineString"; break;
      case "Envelope": // Treat as a polygon
      case "Polygon": strType = "Polygon"; break;
      case "MultiPoint": strType = "MultiPoint"; break;
      case "MultiLineString": strType = "MultiLineString"; break;
      case "MultiPolygon": strType = "MultiPolygon"; break;
      case "GeometryCollection": strType = "GeometryCollection"; break;
    }
    jsonGenerator.writeStringField("type", strType);
    // Write field value
    PointND point;
    switch (geom.getGeometryType()) {
      case "Point":
        // http://wiki.geojson.org/GeoJSON_draft_version_6#Point
        jsonGenerator.writeFieldName("coordinates");
        writePoint(jsonGenerator, geom.getCoordinate());
        break;
      case "LineString":
        // http://wiki.geojson.org/GeoJSON_draft_version_6#LineString
        LineString linestring = (LineString) geom;
        jsonGenerator.writeFieldName("coordinates");
        jsonGenerator.writeStartArray();
        for (int $i = 0; $i < linestring.getNumPoints(); $i++) {
          writePoint(jsonGenerator, linestring.getCoordinateN($i));
        }
        jsonGenerator.writeEndArray();
        break;
      case "Envelope":
        // GeoJSON does not support envelopes as a separate geometry. So, we write it as a polygon
        EnvelopeND envelope = (EnvelopeND) geom;
        jsonGenerator.writeFieldName("coordinates");
        jsonGenerator.writeStartArray(); // Start of polygon
        jsonGenerator.writeStartArray(); // Start of the single linear ring inside the polygon

        // first point
        jsonGenerator.writeStartArray();
        jsonGenerator.writeNumber(envelope.getMinCoord(0));
        jsonGenerator.writeNumber(envelope.getMinCoord(1));
        jsonGenerator.writeEndArray();

        // second point
        jsonGenerator.writeStartArray();
        jsonGenerator.writeNumber(envelope.getMaxCoord(0));
        jsonGenerator.writeNumber(envelope.getMinCoord(1));
        jsonGenerator.writeEndArray();

        // third point
        jsonGenerator.writeStartArray();
        jsonGenerator.writeNumber(envelope.getMaxCoord(0));
        jsonGenerator.writeNumber(envelope.getMaxCoord(1));
        jsonGenerator.writeEndArray();

        // fourth point
        jsonGenerator.writeStartArray();
        jsonGenerator.writeNumber(envelope.getMinCoord(0));
        jsonGenerator.writeNumber(envelope.getMaxCoord(1));
        jsonGenerator.writeEndArray();

        // fifth point (= first point)
        jsonGenerator.writeStartArray();
        jsonGenerator.writeNumber(envelope.getMinCoord(0));
        jsonGenerator.writeNumber(envelope.getMinCoord(1));
        jsonGenerator.writeEndArray();

        jsonGenerator.writeEndArray(); // End of the linear ring
        jsonGenerator.writeEndArray(); // End of the polygon
        break;
      case "Polygon":
        // http://wiki.geojson.org/GeoJSON_draft_version_6#Polygon
        Polygon polygon = (Polygon) geom;
        jsonGenerator.writeFieldName("coordinates");
        // Start the array of rings
        jsonGenerator.writeStartArray();
        for (int $iRing = 0; $iRing < polygon.getNumInteriorRing() + 1; $iRing++) {
          // String the array of points in this ring
          jsonGenerator.writeStartArray();
          LineString ring = $iRing == 0? polygon.getExteriorRing() : polygon.getInteriorRingN($iRing - 1);
          for (int $iPoint = 0; $iPoint < ring.getNumPoints(); $iPoint++)
            writePoint(jsonGenerator, ring.getCoordinateN($iPoint));
          // Close the array of points in this ring
          jsonGenerator.writeEndArray();
        }
        // Close the array of rings
        jsonGenerator.writeEndArray();
        break;
      case "MultiPoint":
        // http://wiki.geojson.org/GeoJSON_draft_version_6#MultiPoint
        jsonGenerator.writeFieldName("coordinates");
        jsonGenerator.writeStartArray();
        for (int iPoint = 0; iPoint < geom.getNumGeometries(); iPoint++)
          writePoint(jsonGenerator, geom.getGeometryN(iPoint).getCoordinate());
        jsonGenerator.writeEndArray(); // End coordinates array
        break;
      case "MultiLineString":
        // http://wiki.geojson.org/GeoJSON_draft_version_6#MultiLineString
        MultiLineString multiLineString = (MultiLineString) geom;
        jsonGenerator.writeFieldName("coordinates");
        jsonGenerator.writeStartArray();
        for (int iLineString = 0; iLineString < multiLineString.getNumGeometries(); iLineString++) {
          jsonGenerator.writeStartArray();
          LineString subls = (LineString) multiLineString.getGeometryN(iLineString);
          for (int $iPoint = 0; $iPoint < subls.getNumPoints(); $iPoint++) {
            writePoint(jsonGenerator, subls.getCoordinateN($iPoint));
          }
          jsonGenerator.writeEndArray(); // End sub-linestring
        }
        jsonGenerator.writeEndArray(); // End coordinates array
        break;
      case "MultiPolygon":
        // http://wiki.geojson.org/GeoJSON_draft_version_6#MultiPolygon
        MultiPolygon multiPolygon = (MultiPolygon) geom;
        jsonGenerator.writeFieldName("coordinates");
        jsonGenerator.writeStartArray(); // Start of the multipolygon
        for (int $iPoly = 0; $iPoly < multiPolygon.getNumGeometries(); $iPoly++) {
          jsonGenerator.writeStartArray(); // Start of the polygon
          Polygon subpoly = (Polygon) multiPolygon.getGeometryN($iPoly);
          // Write exterior ring
          for (int $iRing = 0; $iRing < subpoly.getNumInteriorRing() + 1; $iRing++) {
            jsonGenerator.writeStartArray(); // Start of the ring
            LinearRing ring = (LinearRing) ($iRing == 0? subpoly.getExteriorRing() : subpoly.getInteriorRingN($iRing - 1));
            for (int $iPoint = 0; $iPoint < ring.getNumPoints(); $iPoint++) {
              // Write the point
              writePoint(jsonGenerator, ring.getCoordinateN($iPoint));
            }
            // Close the array of points in the current ring
            jsonGenerator.writeEndArray(); // End of the current ring
          }
          jsonGenerator.writeEndArray(); // End of the current polygon
        }
        jsonGenerator.writeEndArray(); // End of the multipolygon
        break;
      case "GeometryCollection":
        // http://wiki.geojson.org/GeoJSON_draft_version_6#GeometryCollection
        GeometryCollection geometryCollection = (GeometryCollection) geom;
        jsonGenerator.writeFieldName("geometries");
        jsonGenerator.writeStartArray(); // Start of the geometry collection
        for (int $iGeom = 0; $iGeom < geometryCollection.getNumGeometries(); $iGeom++)
          writeGeometryValue(jsonGenerator, (geometryCollection.getGeometryN($iGeom)));
        jsonGenerator.writeEndArray(); // End of the geometry collection
        break;
      default:
        throw new RuntimeException(String.format("Geometry type '%s' is not yet supported in GeoJSON", geom.getGeometryType()));
    }
    jsonGenerator.writeEndObject();
  }

  private static void writePoint(JsonGenerator jsonGenerator, Coordinate p) throws IOException {
    jsonGenerator.writeStartArray();
    jsonGenerator.writeNumber(p.getX());
    jsonGenerator.writeNumber(p.getY());
    jsonGenerator.writeEndArray();
  }

  @Override
  public void close() throws IOException, InterruptedException {
    super.close();
    if (out != null) {
      out.close();
      out = null;
    }
  }
}
