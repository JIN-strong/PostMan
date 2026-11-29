# Building and Running PostMan

This guide covers local setup, dependency bootstrap, build and test commands, Spark
registration, and the user-facing APIs added in the current workspace.

## Verified Environment

The verified local baseline is:

- JDK 11 with `javac`
- Scala 2.12.15
- Apache Spark 3.3.1
- GeoTools 28.3
- Python 3.8 or newer for `scripts/local.py`

No local Scala, Spark, or Hadoop cluster installation is required. The scripts run Spark in
local mode.

On Apple Silicon macOS, `scripts/setup-local.sh` downloads a project-local JDK 11 when
`JAVA_HOME` is not set. On other platforms, set `JAVA_HOME` before running the setup script. The
script also recognizes an existing JDK 8 installation, but current verification uses JDK 11.

## Dependency Bootstrap

When archived JARs are unavailable, the setup script resolves the three module POMs and their
parent POM from public repositories:

- Maven Central
- OSGeo

Maven and dependency caches are placed under `.tools/`:

- `.tools/m2/` contains the Maven repository cache.
- `.tools/resolved/` contains successful dependency snapshots.
- `.tools/classpath/` contains the selected runtime classpath.

The script uses Maven 3.9.9 from `PATH` when available. Otherwise, it downloads and verifies a
project-local Maven distribution under `.tools/`. Re-run the setup command after changing any
POM.

A complete archived `lib/` directory can accelerate setup. The script detects the archived
manifest and fills in Scala compiler, MLlib, and GraphX JARs when needed. Missing archive JARs
automatically use the Maven path. Installation failures retain the Maven or download error for
diagnosis.

The local runner suppresses duplicate SLF4J bindings and stages selected dependencies in one
classpath directory to avoid GeoTools registry conflicts.

## Quick Start

Run from the repository root:

```bash
bash scripts/setup-local.sh
python3 scripts/local.py smoke
```

The smoke operation compiles all three modules, starts Spark in `local[2]` mode, reads the
bundled 10-point sample, and runs a spatial summary. The first compile can take several minutes.

## Build

Compile all modules without running tests:

```bash
python3 scripts/local.py build
```

Build outputs are written to each module's `target/` directory.

The standard Maven build can also compile all modules from the repository root:

```bash
mvn -B "-Dmaven.repo.local=$PWD/.tools/m2" \
  -Dmaven.test.skip=true \
  -DskipTests \
  package
```

If Maven was downloaded by the setup script, replace `mvn` with:

```bash
.tools/apache-maven-3.9.9/bin/mvn
```

## Tests

### Quick Tests

After a successful build, run the two baseline quick suites:

```bash
python3 scripts/local.py test
```

The quick command currently contains seven tests covering spatial statistics and option
configuration.

### Selected Suites

Run selected ScalaTest or JUnit suites for one module. Valid module names are `core`, `raster`,
and `visualization`.

```bash
python3 scripts/local.py test \
  --module raster \
  --suite org.stanalysis.raster.MemoryTileTest \
  --suite org.stanalysis.raster.PixelIteratorTest \
  --work-dir .tools/test-raster
```

Pass `--suite` more than once to run several suites. Suite names must be fully qualified.

### Source Overlays

Pass one or more changed Java or Scala main-source files with `--source`. The runner compiles
them into an isolated directory and places that directory before the module baseline on the
test classpath.

```bash
python3 scripts/local.py test \
  --module raster \
  --suite org.stanalysis.raster.MemoryTileTest \
  --work-dir .tools/test-raster \
  --source raster/src/main/scala/org/stanalysis/raster/MemoryTile.scala
```

Each invocation uses a unique temporary directory under `--work-dir`. Keeping the work directory
under `.tools/` avoids adding generated output to Git.

### Regression Suites

Run the quick suites plus suites whose Scala file names end with `RegressionSuite.scala`:

```bash
python3 scripts/local.py regression
```

The output reports suite and test counts per module. Historical suites that are not discovered
by this command must be selected explicitly with `test --module ... --suite ...`.

## CLI Usage

After a build, run a registered CLI operation:

```bash
python3 scripts/local.py run summary \
  core/src/test/resources/io/test3.points \
  'iformat:point(0,1)' \
  'separator:,'
```

Relative input paths are resolved from the repository root. CLI operations are registered in
each module's `src/main/resources/stanalysis.xml`. Parameters use `key:value` syntax. Quote
values containing parentheses or shell metacharacters.

## SparkSession Registration

Call `STAnalysis.register(spark)` after creating a session and before running spatial SQL. It
registers spatial UDTs and UDFs and installs Shapefile and GeoParquet spatial filter pushdown
rules.

```scala
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.optimization.SpatialFilterPushDownForGeoParquet
import org.stanalysis.STAnalysis

val spark = SparkSession.builder()
  .master("local[2]")
  .appName("postman-example")
  .getOrCreate()

STAnalysis.register(spark)

spark.sql("SELECT ST_Point(1.5, -2.25) AS geom").show()

assert(
  spark.experimental.extraOptimizations
    .exists(_.isInstanceOf[SpatialFilterPushDownForGeoParquet]))
```

Registration is idempotent for the same session. A newly created session must be registered
again. The application owns the session lifecycle. The CLI registers PostMan automatically.

## Spatial and Distance Joins

Import the package object for Scala extensions:

```scala
import org.stanalysis._
```

The fixed-radius DataFrame distance join expands the left geometry envelope for candidate
generation and then performs an exact distance check on the original geometries:

```scala
val matched = left.distanceJoin(right, distance = 25.0)
```

The equivalent RDD API is:

```scala
val matchedRdd = leftRdd.distanceJoin(rightRdd, 25.0)
```

Rules:

- The radius must be finite and non-negative.
- Both inputs must use the same planar CRS.
- Null and empty geometries are skipped.
- Duplicate input records retain their multiplicity.
- Multiple coarse-filter fragments from one record pair produce one output pair.

Per-row radii and spherical or spheroid distance joins are not currently implemented.

## Trajectory Segmentation

`buildTrajectorySegments` constructs time-ordered `LineString` segments from Point records:

```scala
import org.stanalysis._

val segments = points.buildTrajectorySegments(
  groupField = "track",
  timeField = "time",
  maxGapMillis = 300000L)
```

The DataFrame API is:

```scala
val segmentsDf = pointsDf.trajectorySegments(
  groupField = "track",
  timeField = "time",
  maxGapMillis = 300000L)
```

Input behavior:

- `groupField = null` places every valid point in one logical trajectory.
- The time field may be `TimestampType`, epoch-microsecond `LongType`, or ISO-8601
  `StringType`.
- Null times, null group values, null geometries, and empty points are skipped.
- Non-Point geometries fail with a clear error.
- All points in one group must have the same SRID.
- Fragments with fewer than two points are not emitted.

Points are sorted by time and then by stable input partition and row order. A new segment starts
when the gap is greater than `maxGapMillis`. Equality does not split a segment.

Each trajectory group is sorted inside one Spark task. A single trajectory must fit in task
memory. Results are not collected to the driver.

Output fields are:

```text
g
[groupField]
segmentIndex
startTime
endTime
pointCount
```

The group field is omitted when `groupField` is `null`.

## GeoTIFF and Full Affine Transforms

The GeoTIFF reader and writer support translation, scaling, rotation, and shear.

- Zero-shear transforms use ModelTiepoint and ModelPixelScale.
- Full 2D affine transforms use ModelTransformation tag `34264`.
- The reader checks ModelTransformation first and falls back to the legacy tags.
- Non-finite matrices are rejected.

Read metadata without loading the complete raster:

```scala
import org.apache.hadoop.fs.Path
import org.stanalysis.raster.GeoTiffReader

val path = new Path("data/example.tif")
val fs = path.getFileSystem(sc.hadoopConfiguration)
val metadata = GeoTiffReader.getRasterMetadata(fs, path)
```

## Project Layout

| Path | Responsibility |
| --- | --- |
| `core/src/main/scala/org/stanalysis/STAnalysis.scala` | Spark SQL and optimizer registration |
| `core/src/main/scala/org/stanalysis/cli/Main.scala` | CLI and SparkSession entry point |
| `core/src/main/scala/org/stanalysis/package.scala` | Public Scala extension API |
| `core/src/main/{java,scala}/org/stanalysis/core` | Spatial types, statistics, partitioners, and indexes |
| `core/src/main/scala/org/stanalysis/io` | CSV, WKT, Shapefile, GeoJSON, GeoParquet, GPX, KML, and index I/O |
| `core/src/main/scala/org/stanalysis/operations` | Queries, joins, clustering, OD, and trajectory analytics |
| `core/src/main/scala/org/apache/spark/sql` | Spark SQL spatial types, functions, and optimization |
| `raster/src/main` | GeoTIFF/HDF rasters, tiles, raster algebra, and zonal statistics |
| `visualization/src/main` | Multilevel maps, vector tiles, and JVM visualization services |
| `core/src/test/resources` | Small datasets used by local tests |

## Known Limitations

- This is a computation library and CLI project. The visualization module is not a standalone
  frontend application.
- Example paths use repository-relative, generic local, or HDFS addresses. Some historical
  examples still require external experiment data.
- Distance joins are limited to a fixed planar radius.
- Trajectory support currently covers deterministic segment construction. Stop detection,
  speed, map matching, similarity search, and trajectory indexes are not implemented.
- Each trajectory group is processed in one task and must fit in memory.
- Cluster deployment and every historical algorithm have not been revalidated in the current
  workspace.

### Historical Test Issues

The following historical cases require care:

- `ShapefileSourceTest` case `Projection push-down prune non-geometric attributes` can enter an
  infinite loop after counting. Select other cases by name when running that suite.
- `GeoTiffWriterTest` case `Write a GeoTIFF with non-aligned last tile` can fail while decoding
  an empty LZW payload.
- `RasterFileRDDTest` case `Single Partition and number of tiles check` is sensitive to suite
  order and parallelism.

## Current Validation Status

### Build and Non-Spark Tests

- All three modules compile successfully.
- `TimedTrajectorySegmenterSuite`: 7/7 passed.
- `GeoTiffAffineRegressionSuite` plus `GeoTiffReaderTest`: 14/14 passed.
- Python local runner and bootstrap tests: 11/11 passed.
- `git diff --check` passes.

### Spark Runtime Limitation

The current execution sandbox rejects local socket binding when Spark creates its driver
runtime:

```text
java.net.SocketException: Operation not permitted
```

The following suites compile but cannot execute their distributed assertions in this
environment:

- Distance join regressions
- Trajectory segmentation regressions
- Spatial join regressions
- `GeoTiffWriterTest`

Re-run these suites in an environment that permits local loopback sockets:

```bash
python3 scripts/local.py test \
  --module core \
  --suite org.stanalysis.operations.DistanceJoinRegressionSuite \
  --suite org.stanalysis.operations.SpatialJoinScalaTest \
  --suite org.stanalysis.operations.SpatialIntersectionRDDTest \
  --suite org.stanalysis.operations.analyst.trajectory.TimedTrajectoryRegressionSuite \
  --work-dir .tools/spark-regression

python3 scripts/local.py test \
  --module raster \
  --suite org.stanalysis.raster.GeoTiffWriterTest \
  --work-dir .tools/geotiff-writer

python3 scripts/local.py smoke
python3 scripts/local.py regression
```

### Earlier Baseline Results

Earlier successful runs in this workspace reported:

- The local Spark smoke job returned the expected 10 points, minimum coordinate `[1, 2]`, and
  maximum coordinate `[13, 12]`.
- The original quick suites passed 7/7.
- A clean dependency snapshot resolved 353 Maven JARs totaling 274,522,814 bytes.
- The earlier regression baseline reported 82 core tests and 16 raster tests. Additional
  regression suites have been added since that run.

These historical results do not replace a successful run of the newly added Spark suites.

## Example Data

Optional taxi and polygon data is located under `examples/data/polygons/`. The directory is
ignored by Git and is not required for build or quick tests. See
[examples/README.md](examples/README.md).

## Project Identity

The source package namespace and Maven group ID are `org.stanalysis`.

Examples use repository-relative or generic data paths. Third-party licenses, copyright notices,
and original author credits are retained in source files and [NOTICE](NOTICE).
