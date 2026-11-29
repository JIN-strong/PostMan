# Optional Example Data

The `examples/data/polygons/` directory contains optional taxi and polygon datasets used by
some historical experiments. These files are ignored by Git and are not required to build
PostMan or run the quick tests.

## Contents

| File | Description |
| --- | --- |
| `NYC Taxi Zones.zip` | New York City taxi zone boundaries and identifiers |
| `yellow_tripdata_2015-01.parquet` | January 2015 NYC yellow taxi trip records |
| `pa11.snappy.parquet` | Small Polygon/Areal sample dataset |
| `polygons.shp` | Polygon geometry fixture |
| `polygons.shx` | Shapefile geometry index for `polygons.shp` |

## Use

Read the data with repository-relative paths, for example:

```bash
python3 scripts/local.py run summary \
  examples/data/polygons/pa11.snappy.parquet \
  'iformat:geoparquet'
```

Paths passed to PostMan from an application should be valid Spark/Hadoop paths. For local files,
use a local path or a `file:` URI; for cluster data, use the appropriate HDFS or object-store
path.

## Distribution Notes

- The data is intentionally excluded from the normal build and source archive.
- Verify the original dataset licenses and attribution requirements before redistributing these
  files.
- Historical examples may expect additional external datasets that are not included here.
- Removing or omitting this directory does not affect the three-module build or quick tests.
