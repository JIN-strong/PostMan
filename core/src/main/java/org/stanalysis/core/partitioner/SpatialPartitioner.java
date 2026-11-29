
package org.stanalysis.core.partitioner;

import org.stanalysis.common.util.STOptions;
import org.stanalysis.common.util.IntArray;
import org.stanalysis.core.spatialType.EnvelopeND;
import org.stanalysis.core.spatialType.EnvelopeNDLite;
import org.stanalysis.core.spatialType.IFeature;
import org.stanalysis.core.statistics.AbstractHistogram;
import org.stanalysis.core.statistics.Summary;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.spark.Partitioner;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.index.strtree.STRtree;
import scala.Tuple2;

import java.io.Externalizable;
import java.io.PrintStream;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.util.*;

/**
 * An interface for spatially partitioning data into partitions.
 *
 * 
 */
public abstract class SpatialPartitioner extends Partitioner implements Externalizable, Iterable<EnvelopeNDLite> {
    protected Log LOG = LogFactory.getLog(SpatialPartitioner.class);
    private STRtree globalIndex;

    /**
     * Initializes the partitioner before it is first constructed.
     *
     * @param conf     the environment configuration
     * @param disjoint set to true to produce disjoint partitions with probable replication of some features
     */
    public void setup(STOptions conf, boolean disjoint) {
    }

    /**
     * Constructs the histogram using the given parameters. By default, only the summary parameter is provided
     * and the other two parameters {@code sample} and {@code histogram} are {@code null}. If any of these are needed,
     * the parameter should be annotated with {@link Required}. If any of them can be used to improve the results but
     * are not necessarily required, they can be annotated with {@link Preferred}.
     *
     * @param summary       the summary of the input
     * @param sample        a sample points from the input
     * @param histogram     a histogram of the input
     * @param numPartitions the desired number of partitions. This is treated as a loose hint and not a strict value
     */
    public abstract void construct(Summary summary, double[][] sample, AbstractHistogram histogram, int numPartitions);

    /**
     * Find all the overlapping partitions in an envelope (MBR).
     *
     * @param mbr               the MBR to find overlapping partitions
     * @param matchedPartitions an array to use for matched partitions
     */
    public abstract void overlapPartitions(EnvelopeNDLite mbr, IntArray matchedPartitions);

    public void overlapPartitions(EnvelopeND mbr, IntArray matchedPartitions) {
        overlapPartitions(new EnvelopeNDLite(mbr), matchedPartitions);
    }

    /**
     * Returns the single partition that contains the center of the given envelope.
     * This method should return a value in the range [0, {@link #numPartitions()}[
     *
     * @param mbr the minimum bounding rectangle to find a partition
     * @return the ID of the best partition that the given MBR should be assigned to.
     */
    public int overlapPartition(EnvelopeND mbr) {
        return overlapPartition(new EnvelopeNDLite(mbr));
    }

    public int getPartition(Object key) {
        if (key instanceof Integer) return (Integer) key;
        if (key instanceof IFeature)
            return overlapPartition(new EnvelopeNDLite().merge(((IFeature) key).getGeometry()));
        if (key instanceof Geometry) return overlapPartition(new EnvelopeNDLite().merge((Geometry) key));
        if (key instanceof EnvelopeNDLite) return overlapPartition((EnvelopeNDLite) key);
        else throw new RuntimeException("Unsupported key type " + key.getClass());
    }

    public abstract int overlapPartition(EnvelopeNDLite mbr);

    /**
     * Returns the minimum bounding rectangle (MBR) of the given partition.
     *
     * @param partitionID the ID of the partition to get its MBR.
     * @param mbr         output parameter for the MBR to avoid allocation of objects
     */
    public abstract void getPartitionMBR(int partitionID, EnvelopeNDLite mbr);

    public EnvelopeNDLite getPartitionMBR(int partitionID) {
        EnvelopeNDLite mbr = new EnvelopeNDLite(this.getCoordinateDimension());
        getPartitionMBR(partitionID, mbr);
        return mbr;
    }

    /**
     * Returns total number of partitions
     *
     * @return the total number of partitions
     */
    public abstract int numPartitions();

    /**
     * Whether this partitioner is configured to produce disjoint partitions
     *
     * @return {@code true} if this partitions will produce spatially disjoint partitions
     */
    public abstract boolean isDisjoint();

    /**
     * Number of dimensions for this partitioner
     *
     * @return the dimensions of the partitioner
     */
    public abstract int getCoordinateDimension();

    public Metadata getMetadata() {
        return this.getClass().getAnnotation(Metadata.class);
    }

    /**
     * Returns the MBR of the underlying dataset on which the partitioner was created.
     *
     * @return the envelope of the entire partitioner
     */
    public abstract EnvelopeNDLite getEnvelope();

    @Override
    public Iterator<EnvelopeNDLite> iterator() {
        return new EnvelopeIterator(this);
    }

    /**
     * Returns the global index of all partitions. This is used to quickly find the partitions that overlap
     *
     * @return the global index of all partitions
     */
    public STRtree getGlobalIndex() {
        if (globalIndex == null) {
            STRtree strTree = new STRtree();
            for (Map.Entry<Integer, EnvelopeNDLite> entry : getAllPartitions().entrySet()) {
                strTree.insert(entry.getValue().extractEnvelope(), new Tuple2<>(entry.getKey(),entry.getValue().extractEnvelope()));
            }
            strTree.build();
            globalIndex = strTree;
        }
        return globalIndex;
    }

    /**
     * find intersecting partitions for a given MBR
     * @param mbb the MBR to search for partitions
     * @return  a list of intersecting partitions ids
     */
    public List<Integer> insertedPartitionID(Envelope mbb) {
        List<Integer> intersectingPartitions = new ArrayList<>();
        if (numPartitions() >= 20) {
            List<Tuple2<Integer, Envelope>> queryResult;
            if (getGlobalIndex() == null) {
                queryResult = getGlobalIndex().query(mbb);
            } else {
                queryResult = globalIndex.query(mbb);
            }

            for (Tuple2<Integer, Envelope> tuple : queryResult) {
                intersectingPartitions.add(tuple._1());
            }
        } else {
            for (int partitionID = 0; partitionID < numPartitions(); partitionID++) {
                EnvelopeNDLite partitionMBR = getPartitionMBR(partitionID);
                if (partitionMBR.intersectsEnvelope(mbb)) {
                    intersectingPartitions.add(partitionID);
                }
            }
        }
        return intersectingPartitions;
    }

    /**
     * Print all the partition boundaries to a tab-separated file.
     *
     * @param out the output to write to
     */
    public void toWKT(PrintStream out) {
        out.println("PartitionID\tMBR");
        EnvelopeNDLite mbr = new EnvelopeNDLite(this.getCoordinateDimension());
        for (int i = 0; i < numPartitions(); i++) {
            out.print(i);
            out.print('\t');
            this.getPartitionMBR(i, mbr);
            out.println(mbr.toWKT(new StringBuilder()).toString());
        }
    }

    /**
     * Get all the partition boundaries as a Map
     */
    public Map<Integer, EnvelopeNDLite> getAllPartitions() {
        Map<Integer, EnvelopeNDLite> partitionMap = new HashMap<>();
        for (int i = 0; i < numPartitions(); i++) {
            partitionMap.put(i, this.getPartitionMBR(i));
        }
        return partitionMap;
    }

    @Target(ElementType.TYPE)
    @Retention(RetentionPolicy.RUNTIME)
    public @interface Metadata {
        /**
         * Whether this global indexer supports disjoint partitions or not
         *
         * @return {@code true} if disjoint partitioning is supported for this partitioner
         */
        boolean disjointSupported();

        /**
         * The extension used with the global index. Also used for choosing this partitioner from command line.
         *
         * @return the extension including the dot
         */
        String extension();

        /**
         * A short description for this partitioner
         *
         * @return the description of this partitioner
         */
        String description();
    }

    /**
     * Annotates the required parameters of the {@link #construct(Summary, double[][], AbstractHistogram, int)}
     * function in implementation of this interface.
     */
    @Target(ElementType.PARAMETER)
    @Retention(RetentionPolicy.RUNTIME)
    public @interface Required {
    }

    /**
     * Annotates the parameters of the {@link #construct(Summary, double[][], AbstractHistogram, int)}
     * function that can be used but are not required.
     */
    @Target(ElementType.PARAMETER)
    @Retention(RetentionPolicy.RUNTIME)
    public @interface Preferred {
    }

    /**
     * A class to iterate over all partitions
     */
    public class EnvelopeIterator implements Iterator<EnvelopeNDLite> {
        /**
         * The spatial partitioner that this iterates goes over
         */
        private final SpatialPartitioner spatialPartitioner;
        /**
         * The partition that is returned when next is called
         */
        private final EnvelopeNDLite partitionMBR = new EnvelopeNDLite();
        /**
         * The partitioner that will be returned when next is called
         */
        private int iPartition = 0;

        public EnvelopeIterator(SpatialPartitioner p) {
            this.spatialPartitioner = p;
        }

        @Override
        public boolean hasNext() {
            return iPartition < spatialPartitioner.numPartitions();
        }

        @Override
        public EnvelopeNDLite next() {
            spatialPartitioner.getPartitionMBR(iPartition, partitionMBR);
            iPartition++;
            return partitionMBR;
        }
    }
}
