# PostMan

**A Productive System for Spatio-temporal Data Management and Analysis**

PostMan is a distributed spatial and spatio-temporal analytics library for Apache Spark. It
provides vector, raster, trajectory, indexing, partitioning, query, and visualization APIs for
Scala, Java, and Spark SQL.

The implementation builds on Apache Spark, Hadoop, JTS, GeoTools, and the code lineage of the
Beast spatio-temporal analytics system. It includes unified partition management, vector and
raster indexes, two-phase static partitioning (TPSP), spatial filter pushdown, and reusable
DataFrame and RDD extensions.

> Jin, J., Fang, Z., Chen, L., and Gao, Y. *PostMan: A Productive System for Spatio-temporal
> Data Management and Analysis.* Data Science and Engineering **10**(4), 729- (2025).
> [DOI: 10.1007/s41019-025-00302-0](https://doi.org/10.1007/s41019-025-00302-0)

## Highlights

- Spark SQL spatial types, constructors, predicates, functions, and optimizer rules.
- Spatial RDD and DataFrame APIs for range queries, joins, clustering, OD analysis, and
  trajectory construction.
- Fixed-radius distance joins with envelope-based candidate pruning and exact refinement.
- Deterministic trajectory segmentation from timestamped point records.
- GeoTIFF and HDF raster processing, tiled access, zonal statistics, and full 2D affine
  georeferencing.
- CSV, WKT, Shapefile, GeoJSON, GeoParquet, GPX, KML, raster, and spatial index readers and
  writers.
- Grid, R-tree, KD-tree, Hilbert, STR, and other spatial partitioners.
- Local CLI operations for summary, partitioning, spatial joins, and file conversion.
- JVM visualization modules for multilevel maps, vector tiles, and raster overlays.

## Requirements

The verified baseline is:

- JDK 11 with `javac`
- Scala 2.12.15
- Apache Spark 3.3.1
- GeoTools 28.3
- Python 3.8 or newer for the local build scripts

The setup script uses Bash and Python 3.8 or newer. On Apple Silicon macOS it can download a
project-local JDK 11. On other platforms, set `JAVA_HOME` to your JDK 11 installation before
running setup and keep it set when running `scripts/local.py`.

Local mode runs Spark using Maven-resolved dependencies. A fresh setup needs access to Maven
Central and OSGeo. If Maven is unavailable on `PATH`, the setup script downloads it locally.

## Quick Start

Run these commands from the repository root:

```bash
bash scripts/setup-local.sh
python3 scripts/local.py smoke
```

`setup-local.sh` prepares JDK, Maven, and dependency caches under `.tools/`. The `smoke` command
compiles all three modules, starts Spark in `local[2]` mode, reads the bundled point sample, and
runs a spatial summary.

See [RUNNING.md](RUNNING.md) for build details, dependency behavior, test commands, and known
limitations.

## Modules

| Module | Purpose |
| --- | --- |
| `core` | Spatial records, Spark SQL, RDD/DataFrame APIs, partitioners, indexes, I/O, joins, clustering, and trajectory analytics |
| `raster` | GeoTIFF/HDF readers and writers, tile processing, raster algebra, and zonal statistics |
| `visualization` | Multilevel plots, vector tiles, raster rendering, and JVM visualization services |

## API Layers

| API | Entry Point |
| --- | --- |
| Spark SQL | `STAnalysis.register(spark)` followed by spatial SQL functions and types |
| Scala RDD | `import org.stanalysis._` and extensions on `SpatialRDD` |
| Scala DataFrame | `import org.stanalysis._` and extensions such as `spatialJoin`, `distanceJoin`, and `trajectorySegments` |
| Java | `JavaSpatialRDDHelper`, Java predicate and constructor classes, and the public spatial types |
| CLI | `python3 scripts/local.py run <operation> ...` |

## Use with Spark

Register PostMan after creating a `SparkSession` and before running spatial SQL:

```scala
import org.apache.spark.sql.SparkSession
import org.stanalysis.STAnalysis

val spark = SparkSession.builder()
  .master("local[2]")
  .appName("postman-example")
  .getOrCreate()

STAnalysis.register(spark)

spark.sql("SELECT ST_Point(1.5, -2.25) AS geom").show()
```

Registration is idempotent for a session. It installs spatial UDTs and UDFs plus Shapefile and
GeoParquet spatial filter pushdown rules. The application owns the session lifecycle.

## RDD and DataFrame APIs

Import the package object to enable the Scala extensions:

```scala
import org.stanalysis._
```

The package object exposes readers and writers, partitioning, range and KNN queries, spatial
and distance joins, clustering, OD analysis, and trajectory APIs.

### Spatial Join

```scala
import org.stanalysis._
import org.stanalysis.core.operations.SpatialJoinAlgorithms.ESJPredicate

val joined = left.spatialJoin(right, ESJPredicate.Intersects)
```

The same operation is available on DataFrames:

```scala
val joinedDf = leftDf.spatialJoin(rightDf)
```

### Distance Join

`distanceJoin` first expands the left geometry envelope to generate spatial join candidates. It
then filters candidates with the exact distance between the original geometries.

```scala
import org.stanalysis._

val withinFive = buildings.distanceJoin(stations, distance = 5.0)
```

The fixed radius must be finite and non-negative. Both inputs must use the same planar CRS.
Output records preserve the left and right attributes and input multiplicity.

### Trajectory Segments

Timestamped point records can be grouped and converted into deterministic trajectory segments:

```scala
import org.stanalysis._

val segments = points.buildTrajectorySegments(
  groupField = "track",
  timeField = "time",
  maxGapMillis = 5 * 60 * 1000L)
```

For DataFrames:

```scala
val segmentsDf = pointsDf.trajectorySegments(
  groupField = "track",
  timeField = "time",
  maxGapMillis = 5 * 60 * 1000L)
```

The time field may be a Spark `TimestampType`, an epoch-microsecond `LongType`, or an ISO-8601
`StringType`. Each group is sorted inside one Spark task. A single trajectory must therefore fit
in task memory.

## Raster and GeoTIFF

The raster module supports tiled GeoTIFF and HDF access, raster RDDs, local and focal operations,
zonal statistics, and GeoTIFF output.

GeoTIFF georeferencing supports translation, scaling, rotation, and shear. Files without shear
use ModelTiepoint and ModelPixelScale. Full affine transforms use the standard
`ModelTransformation` tag `34264`.

Raster metadata can be read without loading all pixel data:

```scala
import org.apache.hadoop.fs.{FileSystem, Path}
import org.stanalysis.raster.GeoTiffReader

val path = new Path("data/example.tif")
val fs = path.getFileSystem(sc.hadoopConfiguration)
val metadata = GeoTiffReader.getRasterMetadata(fs, path)

println(metadata.g2m)
```

## CLI

Build the project and run a registered operation:

```bash
python3 scripts/local.py build
python3 scripts/local.py run summary \
  core/src/test/resources/io/test3.points \
  'iformat:point(0,1)' \
  'separator:,'
```

CLI operations are registered in each module's `src/main/resources/stanalysis.xml`. Parameters
use the `key:value` form. Quote values containing parentheses or shell metacharacters.

## Tests

Run the quick test suites:

```bash
python3 scripts/local.py test
```

Run discovered regression suites:

```bash
python3 scripts/local.py regression
```

Run selected ScalaTest or JUnit suites in an isolated work directory:

```bash
python3 scripts/local.py test \
  --module raster \
  --suite org.stanalysis.raster.MemoryTileTest \
  --suite org.stanalysis.raster.PixelIteratorTest \
  --work-dir .tools/test-raster
```

See [RUNNING.md](RUNNING.md) for source overlays, exact commands, current validation results,
and historical test limitations.

## Example Data

Optional taxi and polygon data is stored under `examples/data/polygons/`. The data is ignored by
Git and is not required for building or running the quick tests. See
[examples/README.md](examples/README.md).

## Known Limitations

- PostMan is a library and CLI project. The `visualization` module is a JVM component, not a
  standalone web application.
- Distance joins currently support a fixed planar radius. Per-row radii and spherical or
  spheroid distance joins are not implemented.
- Trajectory segmentation is the first trajectory construction API in the public surface. Stop
  detection, speed, map matching, similarity search, and trajectory indexes are not included.
- Some historical tests depend on external data, execution order, or known flaky cases. Check
  [RUNNING.md](RUNNING.md) before treating a historical suite as a clean baseline.
- Cluster deployment and every historical algorithm have not been revalidated in the current
  workspace.

## Citation

```bibtex
@article{postman2025,
  author  = {Jin, J. and Fang, Z. and Chen, L. and Gao, Y.},
  title   = {PostMan: A Productive System for Spatio-temporal Data Management and Analysis},
  journal = {Data Science and Engineering},
  volume  = {10},
  number  = {4},
  pages   = {729--},
  year    = {2025},
  doi     = {10.1007/s41019-025-00302-0}
}
```

## License

PostMan is licensed under [Apache-2.0](LICENSE). Third-party copyright notices are retained in
the source files and [NOTICE](NOTICE).
