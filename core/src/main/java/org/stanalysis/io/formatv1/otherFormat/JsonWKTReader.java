
package org.stanalysis.io.formatv1.otherFormat;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import org.stanalysis.common.util.STOptions;
import org.stanalysis.common.util.OperationParam;
import org.stanalysis.core.spatialType.EnvelopeND;
import org.stanalysis.core.spatialType.Feature;
import org.stanalysis.core.spatialType.IFeature;
import org.stanalysis.io.formatv1.function.FeatureReader;
import org.stanalysis.io.SpatialReaderMetadata;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.TaskAttemptID;
import org.apache.hadoop.mapreduce.lib.input.LineRecordReader;
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.io.ParseException;
import org.locationtech.jts.io.WKTReader;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * A custom record reader to use for a demo
 */
@SpatialReaderMetadata(
        description = "Parses a JSON file with one object per line and an attribute that encodes the geometry as WKT",
        shortName = "jsonwkt",
        extension = ".json"
)
public class JsonWKTReader extends FeatureReader {
    @OperationParam(
            description = "The attribute name that contains the WKT-encoded geometry",
            defaultValue = "boundaryshape"
    )
    public static final String WKTAttribute = "JsonWKTReader.wktattr";
    private static final Log LOG = LogFactory.getLog(JsonWKTReader.class);
    /**
     * An underlying reader to read the input line-by-line
     */
    protected final LineRecordReader lineReader = new LineRecordReader();
    /**
     * The underlying JSON parser
     */
    protected final JsonFactory jsonFactory = new JsonFactory();
    protected final GeometryFactory geometryFactory = FeatureReader.DefaultGeometryFactory;
    /**
     * If the input contains wkt-encoded geometries, this is used to parse them
     */
    protected final WKTReader wktReader = new WKTReader(geometryFactory);
    /**
     * The name of the attribute that contains the WKT-encoded geometry
     */
    protected String wktAttrName;
    /**
     * The mutable Feature
     */
    protected Feature feature;

    @Override
    public void initialize(InputSplit inputSplit, STOptions conf) throws IOException {
        lineReader.initialize(inputSplit, new TaskAttemptContextImpl(conf.loadIntoHadoopConf(null), new TaskAttemptID()));
        this.wktAttrName = conf.getString(WKTAttribute, "boundaryshape");
        setFilterMBR(conf);
        setInterestedFields(conf);
    }

    @Override
    public boolean nextKeyValue() throws IOException {
        boolean recordExists = lineReader.nextKeyValue();
        if (!recordExists)
            return false;
        while (recordExists) {
            // Read the line as text and parse it as JSON
            Text line = lineReader.getCurrentValue();
            JsonParser parser = jsonFactory.createParser(line.getBytes(), 0, line.getLength());
            // Iterate over key-value pairs
            Geometry geometry = null;
            List<String> names = new ArrayList<>();
            List<Object> values = new ArrayList<>();
            boolean correctRecord = true;
            if (parser.nextToken() == JsonToken.START_OBJECT) {
                while (parser.nextToken() != JsonToken.END_OBJECT) {
                    String attrName = parser.getCurrentName();
                    if (attrName.equals(wktAttrName)) {
                        // Read the geometry
                        String wkt = parser.nextTextValue();
                        try {
                            geometry = wktReader.read(wkt);
                            EnvelopeND geometryMBR = new EnvelopeND(geometry.getFactory()).merge(geometry);
                            if (filterMBR != null && !filterMBR.intersectsEnvelope(geometryMBR)) {
                                // Skip to the next record if it doesn't pass the filter
                                correctRecord = false;
                                recordExists = lineReader.nextKeyValue();
                                break;
                            }
                        } catch (ParseException e) {
                            throw new RuntimeException(String.format("Error parsing WKT '%s'", wkt), e);
                        }
                    } else {
                        Object value = null;
                        JsonToken token = parser.nextToken();
                        switch (token) {
                            case VALUE_NUMBER_FLOAT:
                                value = parser.getFloatValue();
                                break;
                            case VALUE_TRUE:
                                value = true;
                                break;
                            case VALUE_FALSE:
                                value = false;
                                break;
                            case VALUE_STRING:
                                value = parser.getText();
                                break;
                            case VALUE_NULL:
                                value = null;
                                break;
                            case VALUE_NUMBER_INT:
                                value = parser.getIntValue();
                                break;
                            default:
                                LOG.warn("Non-supported token value type " + token);
                        }
                        if (value != null) {
                            names.add(attrName);
                            values.add(value);
                        }
                    }
                }
            } else {
                LOG.warn("Expected a JSON object but found " + parser.getCurrentToken());
                recordExists = lineReader.nextKeyValue();
                continue;
            }

            if (correctRecord) {
                feature = Feature.create(geometry, names.toArray(new String[0]), null, values.toArray());
                return true;
            }
        }
        return false;
    }

    @Override
    public IFeature getCurrentValue() {
        return feature;
    }

    @Override
    public float getProgress() throws IOException {
        return lineReader.getProgress();
    }

    @Override
    public void close() throws IOException {
        lineReader.close();
    }
}
