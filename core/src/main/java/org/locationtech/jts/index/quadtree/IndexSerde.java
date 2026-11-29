package org.locationtech.jts.index.quadtree;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import org.stanalysis.common.util.KryoInputToObjectInput;
import org.stanalysis.common.util.KryoOutputToObjectOutput;
import org.stanalysis.core.spatialType.GeometryReader;
import org.stanalysis.core.spatialType.GeometryWriter;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Provides methods to efficiently serialize and deserialize the index.
 * trees are serialized recursively.
 */
public class IndexSerde
{
    GeometryWriter geometryWriter;
    GeometryReader geometryReader;
    public IndexSerde() {
        geometryWriter = new GeometryWriter();
        geometryReader = new GeometryReader(new GeometryFactory());
    }

    public Object read(Kryo kryo, Input input) throws IOException {
        Quadtree index = new Quadtree();
        boolean notEmpty = (input.readByte() & 0x01) == 1;
        if (!notEmpty) { return index; }
//        Number of child nodes.
        int itemSize = input.readInt();
//        Spatial items stored in this node.
        List items = new ArrayList();
        for (int i = 0; i < itemSize; ++i) {
            items.add(geometryReader.parse(new KryoInputToObjectInput(kryo, input)));
        }
        index.getRoot().items = items;
        for (int i = 0; i < 4; ++i) {
            index.getRoot().subnode[i] = readQuadTreeNode(kryo, input);
        }
        return index;
    }

    public void write(Kryo kryo, Output output, Quadtree tree) throws IOException {
        // serialize quadtree index
        if (tree.isEmpty()) {
            output.writeByte(0);
        }
        else {
//            Write the current node before its children.
            output.writeByte(1);
            // write root: serialize the root node separately
            List items = tree.getRoot().getItems();
            output.writeInt(items.size());
            for (Object item : items) {
                geometryWriter.write(item,new KryoOutputToObjectOutput(kryo, output),true);
            }
            Node[] subNodes = tree.getRoot().subnode;
            for (int i = 0; i < 4; ++i) {
                writeQuadTreeNode(kryo, output, subNodes[i]);
            }
        }
    }

/*
    For each node, serialize the node envelope, items, and child count.
    Each node is visited recursively so arbitrary quad-tree depth is supported.
*/
    private void writeQuadTreeNode(Kryo kryo, Output output, Node node) throws IOException {
        // write head first
        if (node == null || node.isEmpty()) {
            output.writeByte(0);
        }
        else { // not empty
            output.writeByte(1);
            // write node information, envelope and level
//            Serialize the node envelope.
            geometryWriter.write(node.getEnvelope(),new KryoOutputToObjectOutput(kryo, output),true);
//            Record the level and child count.
            output.writeInt(node.getLevel());
//            Record the number of spatial items.
            List items = node.getItems();
            output.writeInt(items.size());
//            Serialize spatial items.
            for (Object obj : items) {
                geometryWriter.write(obj,new KryoOutputToObjectOutput(kryo, output),true);
            }
            Node[] subNodes = node.subnode;
            for (int i = 0; i < 4; ++i) {
                writeQuadTreeNode(kryo, output, subNodes[i]);
            }
        }
    }

    private Node readQuadTreeNode(Kryo kryo, Input input) throws IOException {
        boolean notEmpty = (input.readByte() & 0x01) == 1;
        if (!notEmpty) { return null; }
        Envelope envelope = (Envelope) geometryReader.parse(new KryoInputToObjectInput(kryo, input));
        int level = input.readInt();
        Node node = new Node(envelope, level);
        int itemSize = input.readInt();
        List items = new ArrayList();
        for (int i = 0; i < itemSize; ++i) {
            items.add(geometryReader.parse(new KryoInputToObjectInput(kryo, input)));
        }
        node.items = items;
        // read children
        for (int i = 0; i < 4; ++i) {
            node.subnode[i] = readQuadTreeNode(kryo, input);
        }
        return node;
    }
}
