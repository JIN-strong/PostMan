
package org.stanalysis.cli

import org.stanalysis._
import org.stanalysis.common.util.{IntArray, OperationMetadata, OperationParam, STOptions}
import org.stanalysis.core.partitioner.{CellPartitioner, GridPartitioner, IndexHelper}
import org.stanalysis.core.spatialType.{EnvelopeNDLite, Feature, IFeature}
import org.stanalysis.core.statistics.{Summary, Synopsis, UniformHistogram}
import org.stanalysis.core.utils.SpatialDataTypes.{JavaSpatialRDD, SpatialRDD}
import org.stanalysis.io.formatv1.function.ReadWriteMixin.ReadWriteMixinFunctions
import org.stanalysis.io.formatv1.function.{SpatialFileRDD, SpatialOutputFormat, SpatialWriter}
import org.stanalysis.core.operations.SpatialJoinAlgorithms.{ESJDistributedAlgorithm, ESJPredicate}
import org.stanalysis.core.partitioner.rtree.RSBalancePartitioner
import org.stanalysis.operations.query.join.{IntersectingPartition, PartitionOverlap, PlaneSweepSelfJoinIterator, PlaneSweepSpatialJoinIterator, SpatialIntersectionRDD1, SpatialJoinHelper}
import org.locationtech.jts.geom.Envelope
import org.apache.hadoop.fs.Path
import org.apache.spark.api.java.JavaPairRDD
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.LongAccumulator
import org.apache.spark.{HashPartitioner, SparkContext}

import java.io.IOException

@OperationMetadata(shortName = "sj",
  description = "Computes spatial join that finds all overlapping features from two files.",
  inputArity = "2",
  outputArity = "?",
  inheritParams = Array(classOf[SpatialFileRDD], classOf[SpatialOutputFormat]))
object SpatialJoin extends CLIOperation with Logging {

  @OperationParam(description = "The spatial join algorithm to use {'bnlj', 'dj', 'pbsm' = 'sjmr'}.", defaultValue = "auto")
  val SpatialJoinMethod = "SpatialJoin.method"

  @OperationParam(description = "The spatial predicate to use in the join. Supported predicates are {Intersects, MBRIntersects, Contains, Covers, Overlaps, Touches, Crosses, Equals}", defaultValue = "intersects")
  val SpatialJoinPredicate = "SpatialJoin.predicate"

  @OperationParam(description = "Overwrite the output file if it exists", defaultValue = "true")
  val OverwriteOutput = "SpatialJoin.overwrite"

  @OperationParam(description = "Write the output to a file", defaultValue = "true", showInUsage = false)
  val WriteOutput = "SpatialJoin.output"

  @OperationParam(description = "Desired workload (in bytes) per task for spatial join algorithms",
    defaultValue = "32m", showInUsage = false)
  val JoinWorkloadUnit: String = "SpatialJoin.sjworkload"

  @OperationParam(description = "The maximum ratio of replication in PBSM",
    defaultValue = "0.02", showInUsage = false)
  val ReplicationBound: String = "SpatialJoin.pbsm.replication"

  @OperationParam(description = "A multiplier that calculates the size of the PBSM grid",
    defaultValue = "200", showInUsage = false)
  val PBSMMultiplier = "SpatialJoin.pbsmmultiplier"

  @OperationParam(description = "The partitioner to use with PBSM",
    defaultValue = "grid", showInUsage = false)
  val PBSMPartitioner = "SpatialJoin.pbsmpartitioner"

  @OperationParam(description = "Legacy quad-split threshold. Exact joins use original features to preserve pair multiplicity.",
    defaultValue = "1000", showInUsage = false)
  val QuadSplitThreshold: String = "SpatialJoin.quadsplitthreshold"

  /** Instructs spatial join to not keep the geometry of the left dataset (for efficiency) */
  val RemoveGeometry1: String = "SpatialJoin.RemoveGeometry1"

  /** Instructs spatial join to not keep the geometry of the right dataset (for efficiency) */
  val RemoveGeometry2: String = "SpatialJoin.RemoveGeometry2"

  /** The name of the accumulator that records the total number of MBRTests */
  val MBRTestsAccumulatorName = "MBRTests"

  // CLI entry point for spatial joins.
  @throws(classOf[IOException])
  override def run(opts: STOptions, inputs: Array[String], outputs: Array[String], sc: SparkContext): Unit = {
    // Set the split size to 16MB so that the code will not run out of memory
    sc.hadoopConfiguration.setLong("mapred.max.split.size", opts.getSizeAsBytes(JoinWorkloadUnit, "16m"))
    val mbrTests = sc.longAccumulator(MBRTestsAccumulatorName)
    val joinPredicate = opts.getEnumIgnoreCase(SpatialJoinPredicate, ESJPredicate.Intersects)
    val f1rdd = sc.spatialFile(inputs(0), opts.retainIndex(0))
    val f2rdd = sc.spatialFile(inputs(1), opts.retainIndex(1))
    val joinResults = spatialJoin(f1rdd, f2rdd, joinPredicate, null, mbrTests, opts)
    if (opts.getBoolean(WriteOutput, true)) {
      val outPath = new Path(outputs(0))
      // Delete output file if exists and overwrite flag is on
      val fs = outPath.getFileSystem(sc.hadoopConfiguration)
      if (fs.exists(outPath) && opts.getBoolean(SpatialWriter.OverwriteOutput, false))
        fs.delete(outPath, true)
      val resultSize = sc.longAccumulator("resultsize")
      joinResults.map(f1f2 => {
        resultSize.add(1)
        f1f2._1.toString + f1f2._2.toString
      }).saveAsTextFile(outputs(0))
      logInfo(s"Join result size is ${resultSize.value}")
    } else {
      // Skip writing the output. Join count
      val resultSize = joinResults.count()
      logInfo(s"Join result size is ${resultSize}")
    }
    logInfo(s"Total number of MBR tests is ${mbrTests.value}")
  }

  /**
   * Spatial join for two JavaRDDs. A Java shortcut for [[spatialJoin()]]
   *
   * @param r1            first spatial RDD (left)
   * @param r2            second spatial RDD (right)
   * @param joinPredicate the spatial predicate for the join
   * @param joinMethod    the algorithm to use in the join. If null, an algorithm is auto-selected based on the inputs.
   * @param mbrCount      an optional accumulator to keep track of the number of MBR tests
   * @param opts          additional options to further customize the join algorithm
   * @return
   */
  def spatialJoin(r1: JavaSpatialRDD, r2: JavaSpatialRDD, joinPredicate: ESJPredicate,
                  joinMethod: ESJDistributedAlgorithm, mbrCount: LongAccumulator,
                  opts: STOptions): JavaPairRDD[IFeature, IFeature] =
    JavaPairRDD.fromRDD(spatialJoin(r1.rdd, r2.rdd, joinPredicate, joinMethod, mbrCount, opts))

  /**
   * The main entry point for spatial join operations.
   * Performs a spatial join between the given two inputs and returns an RDD of pairs of matching features.
   * This method is a transformation. However, if the [[ESJDistributedAlgorithm.PBSM]] is used, the MBR of the two
   * inputs has to be calculated first which runs a reduce action on each dataset even if the output of the spatial
   * join is not used.
   *
   * You can specify a specific spatial join method through the [[SpatialJoinMethod]] parameter. If not specified, an
   * algorithm will be picked automatically based on the following rules.
   *  - If both datasets are spatially partitioned, the distributed join [[ESJDistributedAlgorithm.DJ]] algorithm is used.
   *  - If the product of the number of partitions of both datasets is less than [[SparkContext.defaultParallelism]],
   *    then the block nested loop join is used [[ESJDistributedAlgorithm.BNLJ]]
   *  - If at least one dataset is partition, then the repartition join is used [[ESJDistributedAlgorithm.REPJ]]
   *  - If none of the above, then the partition based spatial merge join is used [[ESJDistributedAlgorithm.PBSM]]
   *
   * Main spatial join entry point.
   *
   * @param r1            the first (left) dataset
   * @param r2            the second (right) dataset
   * @param joinPredicate the join predicate. The default is [[ESJPredicate.Intersects]] which finds all non-disjoint
   *                      features
   * @param joinMethod    the join algorithm. If not specified the algorithm automatically chooses an algorithm based
   *                      on the heuristic described above.
   * @param mbrCount      an (optional) accumulator to count the number of MBR tests during the algorithm.
   * @return an RDD that contains pairs of matching features.
   */
  def spatialJoin(r1: SpatialRDD, r2: SpatialRDD, joinPredicate: ESJPredicate = ESJPredicate.Intersects,
                  joinMethod: ESJDistributedAlgorithm = null, mbrCount: LongAccumulator = null,
                  opts: STOptions = new STOptions()): RDD[(IFeature, IFeature)] = {
    val removeGeometry1 = opts.getBoolean(RemoveGeometry1, false)
    val removeGeometry2 = opts.getBoolean(RemoveGeometry2, false)
    // If the joinMethod is not set, choose an algorithm automatically according to the following rules
    val joinAlgorithm = if (joinMethod != null) {
      logDebug(s"Use SJ algorithm $joinMethod as provided by user")
      joinMethod
    } else if (r1.isSpatiallyPartitioned && r2.isSpatiallyPartitioned) {
      logDebug("Use SJ algorithm DJ because both inputs are partitioned")
      ESJDistributedAlgorithm.DJ
    } else if (r1.getNumPartitions * r2.getNumPartitions < r1.sparkContext.defaultParallelism) {
      logDebug("Use SJ algorithm BNLJ because the total number of partitions is less than parallelism " +
        s"${r1.getNumPartitions * r2.getNumPartitions} < ${r1.sparkContext.defaultParallelism}")
      ESJDistributedAlgorithm.BNLJ
    } else if (r1.isSpatiallyPartitioned || r2.isSpatiallyPartitioned) {
      logDebug("Use SJ algorithm RepJ because one input is partitioned")
      ESJDistributedAlgorithm.REPJ
    } else {
      logDebug("Use SJ algorithm PBSM because inputs are not partitioned")
      ESJDistributedAlgorithm.PBSM
    }

    // A fragment has no stable original record ID. Even Intersects can match several
    // fragments of the same record, so all predicates refine the original geometries.
    // Keep the existing input block sizing independently of geometry splitting.
    val sizeBlocks = opts.getInt(QuadSplitThreshold, 1000) > 0
    val workload = opts.getSizeAsBytes(JoinWorkloadUnit, "32m")
    def prepare(input: SpatialRDD): SpatialRDD = {
      if (sizeBlocks && input.getNumPartitions > 0 && input.getNumPartitions < input.sparkContext.defaultParallelism &&
          !input.isSpatiallyPartitioned) {
        val desired = input.summary.size / workload
        if (desired > input.getNumPartitions) return input.repartition(desired.toInt)
      }
      input
    }
    val left = prepare(r1)
    val right = prepare(r2)
    val inputsPartitioned = left.isSpatiallyPartitioned && right.isSpatiallyPartitioned

    // Run the spatial join algorithm
    val joinResult: RDD[(IFeature, IFeature)] = joinAlgorithm match {
      case ESJDistributedAlgorithm.BNLJ =>
        spatialJoinBNLJ(left, right, joinPredicate, mbrCount)
      case ESJDistributedAlgorithm.PBSM | ESJDistributedAlgorithm.SJMR =>
        spatialJoinPBSM(left, right, joinPredicate, mbrCount, opts)
      case ESJDistributedAlgorithm.DJ if inputsPartitioned =>
        spatialJoinDJ(left, right, joinPredicate, mbrCount)
      case ESJDistributedAlgorithm.DJ =>
        logWarning("Cannot run DJ with non-partitioned input. Falling back to BNLJ")
        spatialJoinBNLJ(left, right, joinPredicate, mbrCount)
      case ESJDistributedAlgorithm.REPJ =>
        spatialJoinRepJ(left, right, joinPredicate, mbrCount)
      case _other => throw new RuntimeException(s"Unrecognized spatial join method ${_other}. " +
        s"Please specify one of {'pbsm'='sjmr', 'dj', 'repj', 'bnlj'}")
    }
    if (!removeGeometry1 && !removeGeometry2) return joinResult
    def withoutGeometry(f: IFeature): Feature = {
      val attributes = f.schema.indices.filter(_ != f.iGeom)
      new Feature(attributes.map(f.get).toArray, StructType(attributes.map(f.schema(_))))
    }
    joinResult.map { case (a, b) =>
      (if (removeGeometry1) withoutGeometry(a) else a, if (removeGeometry2) withoutGeometry(b) else b)
    }
  }

  /**
   * Distributed join algorithm between spatially partitioned RDDs
   *
   * @param r1            the first set of features
   * @param r2            the second set of features
   * @param joinPredicate the predicate that joins a feature from r1 with a feature in r2
   * @param numMBRTests   a counter that will contain the number of MBR tests
   * @return a pair RDD for joined features
   */
  def spatialJoinDJ(r1: SpatialRDD, r2: SpatialRDD, joinPredicate: ESJPredicate, numMBRTests: LongAccumulator = null):
  RDD[(IFeature, IFeature)] = {
    require(r1.isSpatiallyPartitioned, "r1 should be spatially partitioned")
    require(r2.isSpatiallyPartitioned, "r2 should be spatially partitioned")
    // Closed-cell ownership is defined on XY. An N-D layout may have several
    // replicas at the same XY in different Z cells. Recover its logical records
    // with its own partitioner before the XY broad phase and original predicate.
    if (r1.getSpatialPartitioner.getCoordinateDimension != 2 || r2.getSpatialPartitioner.getCoordinateDimension != 2)
      return spatialJoinBNLJ(r1, r2, joinPredicate, numMBRTests)
    val leftFile = filePartitions(r1)
    val rightFile = filePartitions(r2)
    if ((!leftFile && !r1.getSpatialPartitioner.isDisjoint) || (!rightFile && !r2.getSpatialPartitioner.isDisjoint))
      return spatialJoinBNLJ(r1, r2, joinPredicate, numMBRTests)

    // A stored index carries data bounds but does not record whether or where a row was
    // replicated. Read its ordinary logical rows. Their full geometries can extend beyond
    // a clipped file extent, so collect one actual envelope per logical partition.
    def bounds(input: SpatialRDD, file: Boolean): IndexedSeq[EnvelopeNDLite] = {
      if (!file) return input.partitions.indices.map(i => input.getSpatialPartitioner.getPartitionMBR(i))
      input.mapPartitions { rows =>
        val mbr = new Envelope
        rows.foreach(f => mbr.expandToInclude(f.getGeometry.getEnvelopeInternal))
        Iterator(if (mbr.isNull) new EnvelopeNDLite(2) else new EnvelopeNDLite(mbr))
      }.collect().toIndexedSeq
    }
    val leftBounds = bounds(r1, leftFile)
    val rightBounds = if (r1 eq r2) leftBounds else bounds(r2, rightFile)
    val matchingPartitions = new SpatialIntersectionRDD1(r1, r2, includeBoundary = true, Seq(leftBounds, rightBounds))
    val leftIndex = if (leftFile) None else Some(new SpatialJoinHelper.CellIndex(leftBounds))
    val rightIndex = if (rightFile) None else Some(new SpatialJoinHelper.CellIndex(rightBounds))
    val joined = matchingPartitions.flatMap { case (mbr, (left, right)) =>
      val overlap = mbr.asInstanceOf[PartitionOverlap]
      new PlaneSweepSpatialJoinIterator(left.toArray, right.toArray, mbr, numMBRTests).filter { pair =>
        val a = pair._1.getGeometry.getEnvelopeInternal
        val b = pair._2.getGeometry.getEnvelopeInternal
        val x = math.max(a.getMinX, b.getMinX)
        val y = math.max(a.getMinY, b.getMinY)
        leftIndex.forall(_.ownsReference(overlap.left, a, x, y)) && rightIndex.forall(_.ownsReference(overlap.right, b, x, y)) &&
          checkSpatialRelationship(pair, joinPredicate)
      }
    }
    // Edge-only neighbors need examination, but need not inflate the number of Spark tasks.
    val interiorCount = matchingPartitions.partitions.count { p =>
      val overlap = p.asInstanceOf[IntersectingPartition].intersectionMBR.asInstanceOf[PartitionOverlap]
      overlap.left.intersectsEnvelope(overlap.right)
    }
    r1.sparkContext.setJobGroup("SpatialJoin", s"Distributed join with ${matchingPartitions.getNumPartitions} cell pairs")
    if (interiorCount >= math.max(r1.getNumPartitions, r2.getNumPartitions) && interiorCount < joined.getNumPartitions)
      joined.coalesce(interiorCount)
    else joined
  }

  /**
   * Performs a partition-based spatial-merge (PBSM) join as explained in the following paper.
   * Jignesh M. Patel, David J. DeWitt:
   * Partition Based Spatial-Merge Join. SIGMOD Conference 1996: 259-270
   * https://doi.org/10.1145/233269.233338
   *
   * (Java shortcut)
   *
   * @param r1            the first dataset
   * @param r2            the second dataset
   * @param joinPredicate the join predicate
   * @return a pair RDD for joined features
   */
  def spatialJoinPBSM(r1: JavaSpatialRDD, r2: JavaSpatialRDD, joinPredicate: ESJPredicate)
  : JavaPairRDD[IFeature, IFeature] = spatialJoinPBSM(r1, r2, joinPredicate, null)

  /**
   * Performs a partition-based spatial-merge (PBSM) join as explained in the following paper.
   * Jignesh M. Patel, David J. DeWitt:
   * Partition Based Spatial-Merge Join. SIGMOD Conference 1996: 259-270
   * https://doi.org/10.1145/233269.233338
   *
   * (Java shortcut)
   *
   * @param r1            the first dataset
   * @param r2            the second dataset
   * @param joinPredicate the join predicate
   * @param numMBRTests   (output) the number of MBR tests done during the algorithm
   * @return a pair RDD for joined features
   */
  def spatialJoinPBSM(r1: JavaSpatialRDD, r2: JavaSpatialRDD, joinPredicate: ESJPredicate,
                      numMBRTests: LongAccumulator): JavaPairRDD[IFeature, IFeature] =
    JavaPairRDD.fromRDD(spatialJoinPBSM(r1.rdd, r2.rdd, joinPredicate, numMBRTests))

  /**
   * Performs a partition-based spatial-merge (PBSM) join as explained in the following paper.
   * Jignesh M. Patel, David J. DeWitt:
   * Partition Based Spatial-Merge Join. SIGMOD Conference 1996: 259-270
   * https://doi.org/10.1145/233269.233338
   *
   * @param r1            the first dataset
   * @param r2            the second dataset
   * @param joinPredicate the join predicate
   * @param numMBRTests   (output) the number of MBR tests done during the algorithm
   * @param opts          Additional options for the PBSM algorithm
   * @return a pair RDD for joined features
   */
  def spatialJoinPBSM(r1: SpatialRDD, r2: SpatialRDD, joinPredicate: ESJPredicate, numMBRTests: LongAccumulator = null,
                      opts: STOptions = new STOptions()): RDD[(IFeature, IFeature)] = {
    // Compute the MBR of the intersection area
    val sc = r1.sparkContext
    sc.setJobGroup("Analyzing", "Summarizing r1 and r2 for PBSM")
    val summary1 = r1.summary
    val summary2 = r2.summary
    if (summary1.isEmpty || summary2.isEmpty) return sc.emptyRDD[(IFeature, IFeature)]
    val intersectionMBR = summary1.intersectionEnvelope(summary2)
    if (intersectionMBR.isEmpty) return sc.emptyRDD[(IFeature, IFeature)]
    if ((0 until intersectionMBR.getCoordinateDimension).exists(d => intersectionMBR.getSideLength(d) == 0))
      return spatialJoinBNLJ(r1, r2, joinPredicate, numMBRTests)
    // Divide the intersection MBR based on the input sizes assuming 16MB per cell
    val totalSize = summary1.size + summary2.size
    val numWorkUnits: Int = (totalSize / opts.getSizeAsBytes(JoinWorkloadUnit, "32m")).toInt max sc.defaultParallelism max 1
    val numCells: Int = numWorkUnits * opts.getInt(PBSMMultiplier, 200)
    logDebug(s"PBSM is using $numCells cells")
    val pbsmPartitioner: String = opts.getString(PBSMPartitioner, "grid")

    val partitionerClass = IndexHelper.partitioners(pbsmPartitioner)
    val grid = new GridPartitioner(intersectionMBR, numCells)
    def gridRouting = new SpatialJoinHelper.ClosedGrid(grid)
    val index: SpatialJoinHelper.CellRouting = partitionerClass.newInstance() match {
      case _: GridPartitioner => gridRouting
      case tree: RSBalancePartitioner =>
        val synopses = Seq(Synopsis.getOrCompute(r1), Synopsis.getOrCompute(r2))
        val points = synopses.flatMap(s => s.sample.transpose.toSeq).filter(p => intersectionMBR.containsPoint(p))
        if (points.isEmpty) gridRouting else {
          val summary = new Summary()
          summary.set(intersectionMBR)
          val histogram = new UniformHistogram(intersectionMBR, 128, 128)
          synopses.foreach(s => histogram.mergeNonAligned(s.histogram.asInstanceOf[UniformHistogram]))
          tree.setup(opts, true)
          tree.construct(summary, points.toArray.transpose, histogram, numCells)
          new SpatialJoinHelper.RStarRouting(tree)
        }
      case _ =>
        logWarning(s"PBSM uses grid routing because $pbsmPartitioner does not guarantee full-domain replication")
        gridRouting
    }
    def assign(input: SpatialRDD): RDD[(Int, IFeature)] =
      originalRecords(input).flatMap(f => index.candidates(f.getGeometry.getEnvelopeInternal).map(id => (id, f)))
    val r1Partitioned = assign(r1)
    val r2Partitioned = assign(r2)
    val numPartitions: Int = (r1.getNumPartitions + r2.getNumPartitions) max sc.defaultParallelism max 1
    val joined: RDD[(Int, (Iterable[IFeature], Iterable[IFeature]))] =
      r1Partitioned.cogroup(r2Partitioned, new HashPartitioner(numPartitions))

    sc.setJobGroup("SpatialJoin", s"PBSM is using ${joined.getNumPartitions} partitions")
    joined.flatMap(r => {
      val partitionID = r._1
      new PlaneSweepSpatialJoinIterator(r._2._1.toArray, r._2._2.toArray, null, numMBRTests).filter { pair =>
        val a = pair._1.getGeometry.getEnvelopeInternal
        val b = pair._2.getGeometry.getEnvelopeInternal
        val x = math.max(a.getMinX, b.getMinX)
        val y = math.max(a.getMinY, b.getMinY)
        index.owner(x, y) == partitionID && checkSpatialRelationship(pair, joinPredicate)
      }
    })
  }

  private def filePartitions(input: SpatialRDD): Boolean =
    input.partitions.nonEmpty && input.partitions.forall(_.isInstanceOf[SpatialFileRDD.SpatialFilePartition])

  /** Recover one copy of each replicated record before changing its partitioning.
   * Genuine duplicate input rows independently choose the same owner and are preserved.
   */
  private def originalRecords(input: SpatialRDD): SpatialRDD = {
    if (!input.isSpatiallyPartitioned || filePartitions(input) || !input.getSpatialPartitioner.isDisjoint) return input
    val partitioner = input.getSpatialPartitioner
    input.mapPartitionsWithIndex { (id, rows) =>
      val replicas = new IntArray
      rows.filter { f =>
        val bounds = new EnvelopeNDLite().merge(f.getGeometry)
        replicas.clear()
        partitioner.overlapPartitions(bounds, replicas)
        replicas.isEmpty || replicas.get(0) == id
      }
    }
  }

  /** Java shortcut */
  def spatialJoinBNLJ(r1: JavaSpatialRDD, r2: JavaSpatialRDD,
                      joinPredicate: ESJPredicate, numMBRTests: LongAccumulator): JavaPairRDD[IFeature, IFeature] =
    JavaPairRDD.fromRDD(spatialJoinBNLJ(r1.rdd, r2.rdd, joinPredicate, numMBRTests))

  /** Java shortcut without MBR count */
  def spatialJoinBNLJ(r1: JavaSpatialRDD, r2: JavaSpatialRDD,
                      joinPredicate: ESJPredicate): JavaPairRDD[IFeature, IFeature] =
    JavaPairRDD.fromRDD(spatialJoinBNLJ(r1.rdd, r2.rdd, joinPredicate, null))

  /**
   * Runs a spatial join between the two given RDDs using the block-nested-loop join algorithm.
   *
   * @param r1            the first set of features
   * @param r2            the second set of features
   * @param joinPredicate the predicate that joins a feature from r1 with a feature in r2
   * @return
   */
  def spatialJoinBNLJ(r1: SpatialRDD, r2: SpatialRDD, joinPredicate: ESJPredicate, numMBRTests: LongAccumulator = null)
  : RDD[(IFeature, IFeature)] = {
    // Convert the two RDD to arrays
    val f1: RDD[Array[IFeature]] = originalRecords(r1).glom()
    val f2: RDD[Array[IFeature]] = originalRecords(r2).glom()

    // Combine them using the Cartesian product (as in block nested loop)
    // Build the Cartesian product of input blocks.
    val f1f2 = f1.cartesian(f2)

    // Group Spark jobs for join monitoring.
    r1.sparkContext.setJobGroup("SpatialJoin", s"Block-nested loop join with ${f1f2.getNumPartitions} partitions")

    // For each pair of blocks, run the spatial join algorithm
    f1f2.flatMap(p1p2 => {
      // Extract the two arrays of features
      val p1: Array[IFeature] = p1p2._1
      val p2: Array[IFeature] = p1p2._2

      // Duplicate avoidance MBR is set to infinity (include all space) in the BNLJ algorithm
      val dupAvoidanceMBR = new EnvelopeNDLite(2)
      dupAvoidanceMBR.setInfinite()
      // Join features from both blocks with a plane sweep.
      spatialJoinIntersectsPlaneSweepFeatures(p1, p2, dupAvoidanceMBR, joinPredicate, numMBRTests)
    })
  }

  /**
   * Runs a plane-sweep algorithm between the given two arrays of input features and returns an iterator of
   * pairs of features.
   *
   * @param r               the first set of features
   * @param s               the second set of features
   * @param dupAvoidanceMBR the duplicate avoidance MBR to run the reference point technique.
   * @param joinPredicate   the join predicate to match features
   * @param numMBRTests     an (optional) accumulator to count the number of MBR tests
   * @tparam T1 the type of the first dataset
   * @tparam T2 the type of the second dataset
   * @return an iterator over pairs of features
   */
  private[stanalysis] def spatialJoinIntersectsPlaneSweepFeatures[T1 <: IFeature, T2 <: IFeature]
  (r: Array[T1], s: Array[T2], dupAvoidanceMBR: EnvelopeNDLite, joinPredicate: ESJPredicate,
   numMBRTests: LongAccumulator): TraversableOnce[(IFeature, IFeature)] = {
    if (r.isEmpty || s.isEmpty)
      return Seq()
    logDebug(s"Joining ${r.length} x ${s.length} records using planesweep")
    new PlaneSweepSpatialJoinIterator(r, s, dupAvoidanceMBR, numMBRTests)
      .filter(pair => checkSpatialRelationship(pair, joinPredicate))
  }

  // Define a function to check a specific spatial relationship
  def checkSpatialRelationship(p: (_ <: IFeature, _ <: IFeature), relationship: ESJPredicate): Boolean = {
    try {
      relationship match {
        case ESJPredicate.Contains => p._1.getGeometry.contains(p._2.getGeometry)
        case ESJPredicate.Intersects => p._1.getGeometry.intersects(p._2.getGeometry)
        case ESJPredicate.Covers => p._1.getGeometry.covers(p._2.getGeometry)
        case ESJPredicate.Overlaps => p._1.getGeometry.overlaps(p._2.getGeometry)
        case ESJPredicate.Touches => p._1.getGeometry.touches(p._2.getGeometry)
        case ESJPredicate.Crosses => p._1.getGeometry.crosses(p._2.getGeometry)
        case ESJPredicate.Equals => p._1.getGeometry.equals(p._2.getGeometry)
        case ESJPredicate.MBRIntersects =>
          val env1: EnvelopeNDLite = new EnvelopeNDLite().merge(p._1.getGeometry)
          val env2: EnvelopeNDLite = new EnvelopeNDLite().merge(p._2.getGeometry)
          env1.intersectsEnvelope(env2)
      }
    } catch {
      case e: RuntimeException => logWarning("Error comparing records", e); false
    }
  }

  /** *
   * Repartition join algorithm between two datasets: r1 is spatially disjoint partitioned and r2 is not
   *
   * @param r1            the first dataset
   * @param r2            the second dataset
   * @param joinPredicate the join predicate
   * @param numMBRTests   an optional accumulator that counts the number of MBR tests
   * @return an RDD of pairs of matching features
   */
  def spatialJoinRepJ(r1: SpatialRDD, r2: SpatialRDD, joinPredicate: ESJPredicate, numMBRTests: LongAccumulator = null):
  RDD[(IFeature, IFeature)] = {
    require(r1.isSpatiallyPartitioned || r2.isSpatiallyPartitioned,
      "Repartition join requires at least one of the two datasets to be spatially partitioned")
    // A persisted data extent may be tighter than the logical geometries. It cannot
    // serve as a repartitioning grid. Both inputs can still use DJ's measured bounds.
    if (filePartitions(r1) || filePartitions(r2)) {
      if (r1.isSpatiallyPartitioned && r2.isSpatiallyPartitioned) return spatialJoinDJ(r1, r2, joinPredicate, numMBRTests)
      return spatialJoinBNLJ(r1, r2, joinPredicate, numMBRTests)
    }
    // Choose which dataset to repartition, 1 for r1, and 2 for r2
    // If only one dataset is partitioned, always repartition the other one
    // If both are partitioned, repartition the smaller one
    val whichDatasetToPartition: Int = if (!r1.isSpatiallyPartitioned)
      1
    else if (!r2.isSpatiallyPartitioned)
      2
    else {
      import scala.concurrent.ExecutionContext.Implicits.global
      import scala.concurrent.duration._
      import scala.concurrent.{Await, Future}
      // Choose the smaller dataset
      r1.sparkContext.setJobGroup("Analyzing", "Estimating the size of r1 and r2 for REPJ")
      val mbr1Async = Future {
        r1.summary
      }
      val mbr2Async = Future {
        r2.summary
      }
      val size1: Long = Await.result(mbr1Async, Duration.Inf).size
      val size2: Long = Await.result(mbr2Async, Duration.Inf).size
      if (size1 < size2) 1 else 2
    }
    val (r1Partitioned: SpatialRDD, r2Partitioned: SpatialRDD) = if (whichDatasetToPartition == 1) {
      // Repartition r1 according to r2
      val referencePartitioner = new CellPartitioner(r2.getSpatialPartitioner)
      val r1Partitioned = r1.spatialPartition(referencePartitioner)
      (r1Partitioned, r2)
    } else {
      // Repartition r2 according to r1
      val referencePartitioner = new CellPartitioner(r1.getSpatialPartitioner)
      val r2Partitioned = r2.spatialPartition(referencePartitioner)
      (r1, r2Partitioned)
    }
    spatialJoinDJ(r1Partitioned, r2Partitioned, joinPredicate, numMBRTests)
  }

  /**
   * Runs a self-join on the given set of data.
   * @param r the set of features to self-join
   * @param joinPredicate
   * @param numMBRTests
   * @return
   */
  def selfJoinDJ(r: SpatialRDD, joinPredicate: ESJPredicate, numMBRTests: LongAccumulator = null):
  RDD[(IFeature, IFeature)] = {
    val rPartitioned = if (r.isSpatiallyPartitioned && r.getSpatialPartitioner.isDisjoint) r
    else r.spatialPartition(classOf[RSBalancePartitioner], r.getNumPartitions, "disjoint" -> true)
    val partitioner = rPartitioned.getSpatialPartitioner
    rPartitioned.mapPartitionsWithIndex((id, features) => {
      val refPointMBR: EnvelopeNDLite = partitioner.getPartitionMBR(id)
      new PlaneSweepSelfJoinIterator(features.toArray, refPointMBR, numMBRTests)
        .filter(pair => checkSpatialRelationship(pair, joinPredicate))
    })
  }

}
