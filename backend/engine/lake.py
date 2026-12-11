"""Parquet lakehouse — the analytical storage layer.

Layout (local folder or ADLS Gen2 `abfss://<container>@<account>.dfs.core.windows.net/...`):

    <lake>/bronze/events/topic=<t>/ingest_date=<d>/<batch>.parquet   append-only raw events
    <lake>/silver/<table>/...                                        cleaned, conformed tables
    <lake>/gold/<table>/...                                          business marts
    <lake>/features/<table>/...                                      ML feature tables
    <lake>/quarantine/rows/...                                       rejected rows with reasons

MongoDB stays the operational/serving store for the app; the lake is what Spark,
the Postgres warehouse loader, data-science notebooks, Databricks and Azure ML read.
"""

from __future__ import annotations

import json
import logging
import posixpath
import uuid
from datetime import datetime, timezone
from typing import Any, Iterable

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as pads
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from lib.settings import get_settings

logger = logging.getLogger(__name__)

LAYERS = ("bronze", "silver", "gold", "features", "quarantine")

# Mongo collection → (layer, table, partition columns) exported after every pipeline run.
EXPORTS: dict[str, tuple[str, str, list[str]]] = {
    "silver_customers": ("silver", "customers", []),
    "silver_suppliers": ("silver", "suppliers", []),
    "silver_products": ("silver", "products", []),
    "silver_orders": ("silver", "orders", ["order_month"]),
    "silver_order_items": ("silver", "order_items", []),
    "silver_shipments": ("silver", "shipments", []),
    "silver_payments": ("silver", "payments", []),
    "gold_daily_metrics": ("gold", "daily_metrics", []),
    "gold_customer_360": ("gold", "customer_360", []),
    "gold_supplier_scorecard": ("gold", "supplier_scorecard", []),
}


# ------------------------------------------------------------------ filesystem
def _fs_and_root() -> tuple[pafs.FileSystem, str]:
    s = get_settings()
    uri = s.lake_uri
    if s.lake_is_local:
        root = uri.removeprefix("file://")
        return pafs.LocalFileSystem(), root
    if uri.startswith(("abfs://", "abfss://", "az://")):
        import adlfs  # noqa: F401  (registers the abfs protocol for fsspec)
        import fsspec

        proto, rest = uri.split("://", 1)
        container_part, path = (rest.split("/", 1) + [""])[:2]
        container = container_part.split("@", 1)[0]
        account = container_part.split("@", 1)[1].split(".", 1)[0] if "@" in container_part else None
        opts = dict(s.lake_storage_options)
        if account:
            opts.setdefault("account_name", account)
        fs = fsspec.filesystem("abfs", **opts)
        return pafs.PyFileSystem(pafs.FSSpecHandler(fs)), posixpath.join(container, path).rstrip("/")
    fs, root = pafs.FileSystem.from_uri(uri)  # s3://, gs://, hdfs:// …
    return fs, root


def table_path(layer: str, table: str) -> str:
    if layer not in LAYERS:
        raise ValueError(f"unknown lake layer {layer!r}")
    _, root = _fs_and_root()
    return posixpath.join(root, layer, table)


def spark_path(layer: str, table: str) -> str:
    """Path as Spark/Databricks address it (abfss:// URIs are passed through)."""
    s = get_settings()
    base = s.lake_uri.removeprefix("file://")
    return posixpath.join(base, layer, table)


# ------------------------------------------------------------------ arrow conversion
def _is_str_list(v: Any) -> bool:
    return isinstance(v, list) and all(isinstance(x, str) for x in v)


def _normalize_object_column(s: pd.Series) -> pd.Series:
    non_null = s.dropna()
    if non_null.empty:
        return s.astype("string")
    kinds = {type(v) for v in non_null}
    if kinds <= {str}:
        return s.astype("string")
    if kinds <= {datetime, pd.Timestamp}:
        return pd.to_datetime(s, utc=True)
    if kinds <= {bool, np.bool_}:
        return s.astype("boolean")
    if kinds <= {int, float, np.integer, np.floating} and not (kinds & {bool}):
        return pd.to_numeric(s, errors="coerce")
    if kinds == {list} and all(_is_str_list(v) for v in non_null):
        return s  # list<string> is a native Parquet type (e.g. quality_flags)
    if kinds & {dict, list}:
        return s.map(lambda v: None if v is None else json.dumps(v, default=str, sort_keys=True))
    return s.map(lambda v: None if v is None else str(v))  # ObjectId, date, mixed → text


def to_arrow(df: pd.DataFrame) -> pa.Table:
    """Arrow-safe conversion: nested dicts/lists → JSON text, ObjectId/mixed → text,
    datetimes → UTC timestamps, bool/number object columns → typed columns."""
    out = df.copy()
    for col in out.columns:
        s = out[col]
        if pd.api.types.is_datetime64_any_dtype(s):
            out[col] = pd.to_datetime(s, utc=True)
        elif s.dtype == object:
            out[col] = _normalize_object_column(s)
    return pa.Table.from_pandas(out, preserve_index=False)


# ------------------------------------------------------------------ write / read
def write_table(layer: str, table: str, df: pd.DataFrame, mode: str = "overwrite",
                partition_cols: Iterable[str] | None = None) -> dict:
    """Write a DataFrame as Parquet. overwrite = replace the table atomically per call;
    append = add new files (unique names, so concurrent appends never collide)."""
    fs, _ = _fs_and_root()
    path = table_path(layer, table)
    if mode == "overwrite":
        try:
            fs.delete_dir(path)
        except (FileNotFoundError, OSError):
            pass
    fs.create_dir(path, recursive=True)
    if df.empty:
        return {"table": f"{layer}/{table}", "rows": 0, "mode": mode}
    tbl = to_arrow(df)
    parts = [c for c in (partition_cols or []) if c in tbl.column_names]
    pads.write_dataset(
        tbl, path, filesystem=fs, format="parquet",
        partitioning=parts or None, partitioning_flavor="hive" if parts else None,
        basename_template=f"part-{uuid.uuid4().hex[:12]}-{{i}}.parquet",
        existing_data_behavior="overwrite_or_ignore",
        file_options=pads.ParquetFileFormat().make_write_options(compression="zstd"),
    )
    return {"table": f"{layer}/{table}", "rows": int(tbl.num_rows), "mode": mode, "partitions": parts}


def table_exists(layer: str, table: str) -> bool:
    fs, _ = _fs_and_root()
    info = fs.get_file_info(table_path(layer, table))
    return info.type == pafs.FileType.Directory


def read_table(layer: str, table: str, columns: list[str] | None = None, filter_expr: Any = None) -> pd.DataFrame:
    fs, _ = _fs_and_root()
    path = table_path(layer, table)
    if not table_exists(layer, table):
        return pd.DataFrame(columns=columns or [])
    ds = pads.dataset(path, filesystem=fs, format="parquet", partitioning="hive")
    return ds.to_table(columns=columns, filter=filter_expr).to_pandas()


def describe_tables() -> list[dict]:
    """Catalog of every lake table: rows from Parquet footers (no data scan), files, bytes, schema."""
    if not get_settings().lake_enabled:
        return []
    fs, root = _fs_and_root()
    out: list[dict] = []
    for layer in LAYERS:
        base = posixpath.join(root, layer)
        if fs.get_file_info(base).type != pafs.FileType.Directory:
            continue
        for entry in fs.get_file_info(pafs.FileSelector(base)):
            if entry.type != pafs.FileType.Directory:
                continue
            files = [f for f in fs.get_file_info(pafs.FileSelector(entry.path, recursive=True))
                     if f.type == pafs.FileType.File and f.path.endswith(".parquet")]
            rows, size, schema = 0, 0, None
            for f in files:
                size += f.size or 0
                with fs.open_input_file(f.path) as fh:
                    meta = pq.ParquetFile(fh).metadata
                    rows += meta.num_rows
                    if schema is None:
                        schema = meta.schema.to_arrow_schema()
            modified = max((f.mtime for f in files if f.mtime), default=None)
            out.append({
                "layer": layer, "table": entry.base_name, "path": entry.path,
                "rows": rows, "files": len(files), "bytes": size,
                "columns": [{"name": n, "type": str(t)} for n, t in zip(schema.names, schema.types)] if schema else [],
                "modified_at": modified.replace(tzinfo=timezone.utc).isoformat() if modified else None,
            })
    return out


# ------------------------------------------------------------------ bronze landing
def _json_default(v: Any) -> Any:
    if isinstance(v, datetime):
        return (v if v.tzinfo else v.replace(tzinfo=timezone.utc)).isoformat()
    return str(v)


def bronze_frame(docs: list[dict], batch_id: str) -> pd.DataFrame:
    """Bronze rows keep the raw payload as JSON text (schema-on-read per topic).
    `seq` preserves arrival order inside the batch (first-write-wins de-duplication)."""
    now = datetime.now(timezone.utc)
    rows = []
    for seq, d in enumerate(docs):
        occurred = d.get("occurred_at")
        rows.append({
            "event_id": d["event_id"], "topic": d["topic"], "type": d.get("type", ""),
            "entity_id": str(d.get("entity_id") or ""),
            "payload": json.dumps(d.get("payload", {}), default=_json_default),
            "occurred_at": occurred if isinstance(occurred, datetime) else pd.to_datetime(occurred, utc=True, errors="coerce"),
            "seed": d.get("seed", ""), "via_stream": bool(d.get("via_stream", False)),
            "ingested_at": now, "batch_id": batch_id, "seq": seq, "ingest_date": now.date().isoformat(),
        })
    df = pd.DataFrame(rows)
    if not df.empty:
        df["occurred_at"] = pd.to_datetime(df["occurred_at"], utc=True, errors="coerce")
    return df


def append_bronze(docs: list[dict], batch_id: str | None = None) -> dict:
    if not docs or not get_settings().lake_enabled:
        return {"rows": 0}
    batch_id = batch_id or uuid.uuid4().hex
    return write_table("bronze", "events", bronze_frame(docs, batch_id), mode="append",
                       partition_cols=["topic", "ingest_date"])


def bronze_batches() -> list[str]:
    """Distinct ingest batch ids in the bronze lake (used as the Spark watermark unit)."""
    if not table_exists("bronze", "events"):
        return []
    df = read_table("bronze", "events", columns=["batch_id"])
    return sorted(df["batch_id"].dropna().unique().tolist())


# ------------------------------------------------------------------ export (pandas engine)
async def export_from_mongo(db, collections: Iterable[str] | None = None) -> list[dict]:
    """Snapshot Mongo silver/gold collections into the lake (pandas engine path).
    The Spark engine writes the lake natively and does not use this."""
    if not get_settings().lake_enabled:
        return []
    results = []
    for coll in (collections or EXPORTS.keys()):
        layer, table, parts = EXPORTS[coll]
        rows = await db[coll].find({}, {"_id": 0}).to_list(None)
        df = pd.DataFrame(rows)
        if coll == "silver_orders" and not df.empty:
            df["order_month"] = pd.to_datetime(df["order_date"], utc=True).dt.strftime("%Y-%m")
        results.append(write_table(layer, table, df, mode="overwrite", partition_cols=parts))
    return results
