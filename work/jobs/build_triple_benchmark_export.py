"""Derive an immutable three-copy benchmark export from full cohort history.

Preserve the delivery files and source schemas, and distinguish copied IDs
so distinct order counts scale. Publish a separate export and its manifest
only after the row and file totals reconcile.
"""

import argparse
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
from pathlib import Path
from shutil import copy2
from tempfile import TemporaryDirectory
from typing import Any, cast

import pyarrow as pa
from pyarrow import compute as pc
from pyarrow import parquet as pq


COPIES = (1, 2, 3)
SOURCES = ("clickstream", "orders")
EXPECTED = {"clickstream": 107_923_388, "orders": 5_310_290}
type ArrowArray = pa.Array[Any]


def copy_delivery(source: Path, root: Path, output: Path, dataset: str) -> tuple[int, int, int, str]:
    """Write three same-schema copies while buffering only one record batch."""
    relative = source.relative_to(root / dataset)
    with pq.ParquetFile(source) as parquet, ExitStack() as stack:
        schema = parquet.schema_arrow
        codecs = {
            parquet.metadata.row_group(0).column(position).compression.lower()
            for position in range(parquet.metadata.num_columns)
        }
        codec = next(iter(codecs))
        if len(codecs) != 1 or codec not in ("snappy", "zstd"):
            raise ValueError(f"Unsupported generator compression {codecs} in {relative}")
        targets = [output / dataset / f"copy-{index}" / relative for index in COPIES]
        writers: list[pq.ParquetWriter] = []
        for target in targets:
            target.parent.mkdir(parents=True, exist_ok=True)
            writers.append(stack.enter_context(pq.ParquetWriter(target, schema, compression=codec)))

        # Apply the same prefix to linked event and order IDs, including all
        # versions of an order. Arrow's default join policy preserves nulls.
        identifiers = [
            index for index, field in enumerate(schema.names) if field in ("event_id", "order_id")
        ]
        written = 0
        # Arrow supports scalar strings in this kernel at runtime. Its stubs
        # describe only the array-only overload.
        prefix_values = cast("Callable[[str, ArrowArray, str], ArrowArray]",
                             getattr(pc, "binary_join_element_wise"))
        for batch in parquet.iter_batches(batch_size=65_536):  # pyright: ignore[reportUnknownMemberType]
            for index, writer in zip(COPIES, writers, strict=True):
                columns = list(cast("list[ArrowArray]", batch.columns))  # pyright: ignore[reportUnknownMemberType]
                prefix = f"copy-{index}:"
                for position in identifiers:
                    columns[position] = prefix_values(prefix, columns[position], "")
                copy = pa.RecordBatch.from_arrays(columns, schema=schema)  # pyright: ignore[reportUnknownMemberType]
                writer.write_batch(copy)
            written += batch.num_rows
        if written != parquet.metadata.num_rows:
            raise ValueError(f"Source row count mismatch for {relative}")
    return (
        written, source.stat().st_size, sum(path.stat().st_size for path in targets),
        codec,
    )


def build(source: Path, target: Path) -> None:
    """Stage all copies in a sibling directory, then publish one complete export."""
    if target.exists() or target.is_relative_to(source):
        raise ValueError("Choose a new output directory outside the raw export")
    if not target.parent.is_dir():
        raise ValueError("The output parent directory must already exist")
    with TemporaryDirectory(prefix=".triple-benchmark-", dir=target.parent) as temporary:
        output = Path(temporary) / "export"
        output.mkdir()
        manifest: dict[str, object] = {
            "cohort": "cohort_1", "source": source.name, "copies": len(COPIES)
        }
        for dataset in SOURCES:
            paths = sorted((source / dataset).rglob("*.parquet"))
            print(f"Copying {len(paths):,} {dataset} deliveries", flush=True)
            rows = original_bytes = derived_bytes = 0
            codec_counts: Counter[str] = Counter()
            with ThreadPoolExecutor(max_workers=4) as executor:
                results = executor.map(
                    copy_delivery, paths, [source] * len(paths),
                    [output] * len(paths), [dataset] * len(paths),
                )
                for count, old_size, new_size, codec in results:
                    rows += count
                    original_bytes += old_size
                    derived_bytes += new_size
                    codec_counts[codec] += 1
            if rows != EXPECTED[dataset]:
                raise ValueError(f"{dataset}: expected full assigned export, got {rows:,} rows")
            entry = {
                "source_files": len(paths), "source_rows": rows, "source_bytes": original_bytes,
                "derived_files": len(paths) * len(COPIES), "derived_rows": rows * len(COPIES),
                "derived_bytes": derived_bytes,
                "derived_files_by_codec": {
                    codec: count * len(COPIES) for codec, count in codec_counts.items()
                },
            }
            manifest[dataset] = entry
            print(json.dumps(entry, sort_keys=True), flush=True)
        reference = output / "reference"
        reference.mkdir()
        for name in ("products.parquet", "promotions.csv"):
            copy2(source / "reference" / name, reference / name)
        (output / "benchmark_manifest.json").write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        output.rename(target)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    build(args.source.resolve(), args.out.resolve())


if __name__ == "__main__":
    main()
