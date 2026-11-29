
package org.stanalysis.common;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.Serializer;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import org.locationtech.jts.index.quadtree.IndexSerde;
import org.locationtech.jts.index.quadtree.Quadtree;
import org.locationtech.jts.index.strtree.STRtree;

import java.io.IOException;
import java.io.Serializable;

/**
 * Provides methods to efficiently serialize and deserialize spatialIndex types.
 * <p>
 * Support Quadtree, STRtree types
 * <p>
 * trees are serialized recursively.
 */
public class SpatialIndexSerde extends Serializer implements Serializable {


    @Override
    public void write(Kryo kryo, Output output, Object o) {
        if (o instanceof Quadtree) {
            // serialize quadtree index
            writeType(output, Type.QUADTREE);
            Quadtree tree = (Quadtree) o;
            IndexSerde indexSerde = new IndexSerde();
            try {
                indexSerde.write(kryo, output, tree);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        } else if (o instanceof STRtree) {
            //serialize rtree index
            writeType(output, Type.RTREE);
            STRtree tree = (STRtree) o;
            org.locationtech.jts.index.strtree.IndexSerde indexSerde = new org.locationtech.jts.index.strtree.IndexSerde();
            try {
                indexSerde.write(kryo, output, tree);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        } else {
            throw new UnsupportedOperationException(" index type not supported ");
        }
    }

    @Override
    public Object read(Kryo kryo, Input input, Class aClass) {
        byte typeID = input.readByte();
        Type indexType = Type.fromId(typeID);
        switch (indexType) {
            case QUADTREE: {
                IndexSerde indexSerde = new IndexSerde();
                try {
                    return indexSerde.read(kryo, input);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }
            case RTREE: {
                org.locationtech.jts.index.strtree.IndexSerde indexSerde = new org.locationtech.jts.index.strtree.IndexSerde();
                try {
                    return indexSerde.read(kryo, input);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }
            default: {
                throw new UnsupportedOperationException("can't deserialize spatial index of type" + indexType);
            }
        }
    }

    private void writeType(Output output, Type type) {
        output.writeByte((byte) type.id);
    }

    private enum Type {

        QUADTREE(0), RTREE(1);

        private final int id;

        Type(int id) {
            this.id = id;
        }

        public static Type fromId(int id) {
            for (Type type : values()) {
                if (type.id == id) {
                    return type;
                }
            }

            return null;
        }
    }
}
