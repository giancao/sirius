# =============================================================================
# Copyright 2025, Sirius Contributors.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
# in compliance with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software distributed under the License
# is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
# or implied. See the License for the specific language governing permissions and limitations under
# the License.
# =============================================================================

import argparse
from collections import Counter
import csv
import datetime as datetime_module
import filecmp
import glob
import hashlib
import json
import math
import os
import re
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import date, datetime, time as dtime, timedelta
from decimal import Decimal
from urllib.parse import urlsplit

import duckdb
from comparison_report import write_comparison
from parquet_output import copy_statements, export_metadata, compare_exports
from queries import (
    queries_for_scale_factor,
    scale_factor_metadata_value,
)
from tpch_pin_columns import (
    emit_pin,
    emit_pin_all,
    emit_unpin,
    emit_unpin_all,
)


REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def log(msg):
    """Timestamped, flushed progress log so hangs are visible in real time."""
    ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    print(f"[{ts}] {msg}", flush=True)


# `--profile` names a cache state to measure. Each profile fixes what Sirius
# caches, what retires it, the iteration ordering, and what is flushed between
# runs -- setting those independently is how a "cold" number ends up measured
# over a warm page cache. The OS page cache is dropped once at startup either
# way; the *_between flags are about doing it again between runs.
PROFILES = {
    # The connection is deliberately NOT renewed: dropping the context would
    # also throw away the GPU context and compiled plans, which is not what
    # this is measuring.
    "cold": {
        "ordering": "sequential",
        "cache_mode": "cucs",
        # Leave eviction untouched: the per-query reset_sirius_cache() below is
        # what makes this profile cold, so there is no need to also dictate the
        # eviction policy. None means "override nothing" -- the user's config
        # value (or the Sirius default when unset) is used as-is.
        "eviction": None,
        "drop_os_cache_between": True,
        "reset_cache_between": True,
        "summary": (
            "cold: per-query OS cache drop + reset_sirius_cache(), round-robin, "
            "one connection"
        ),
    },
    # Round-robin means a query's second iteration comes after every other query
    # has run, so it finds an LRU cache under real pressure rather than its own
    # leftovers.
    "lukewarm": {
        "ordering": "sequential",
        "cache_mode": "cucs",
        "eviction": "lru",
        "drop_os_cache_between": False,
        "reset_cache_between": False,
        "summary": (
            "lukewarm: OS cache dropped once at start, LRU retention, round-robin"
        ),
    },
    "hot": {
        "ordering": "grouped",
        "cache_mode": "cucs",
        # LRU, not idle: back-to-back iterations of one query leave the cache
        # briefly idle between runs, and idle eviction would dispose exactly the
        # chunks the next iteration is about to re-read -- measuring a cold read
        # under the name "hot".
        "eviction": "lru",
        "drop_os_cache_between": False,
        "reset_cache_between": False,
        "summary": (
            "hot: OS cache dropped once at start, iterations back-to-back per query"
        ),
    },
}
PROFILE_CHOICES = tuple(PROFILES)

# `--mode` is an orthogonal knob that fixes BOTH the iteration ordering and the
# granularity at which the cache is flushed. Unlike `--profile` (which chooses
# a cache mode/eviction profile), `--mode` always drops the OS page cache and
# resets the Sirius cache -- its whole purpose is to place that drop -- so the
# only thing that varies is WHERE the drop happens relative to the query loop:
#
#   isolated:   drop q1  drop q2  drop q3 ...      (flush before every query run)
#   sequential: drop q1 q2 ... q22  drop q1 q2 ...  (flush once per iteration)
#   grouped:    drop q1 q1 q1 ...  drop q2 q2 q2 ... (flush once per query group)
#
# `drop_scope` is read by the runners; `ordering` picks the runner.
MODE_PROFILES = {
    "isolated": {
        "ordering": "grouped",
        "drop_scope": "run",
        "summary": "cache dropped before every single query run",
    },
    "sequential": {
        "ordering": "sequential",
        "drop_scope": "iteration",
        "summary": "round-robin; cache dropped once at the start of each iteration",
    },
    "grouped": {
        "ordering": "grouped",
        "drop_scope": "group",
        "summary": (
            "iterations back-to-back per query; cache dropped once before each "
            "per-query group"
        ),
    },
}
MODE_CHOICES = tuple(MODE_PROFILES)

# Used when --profile is absent. Inert by design: None cache settings mean
# "override nothing", so the run measures what the user's own YAML asks for.
DEFAULT_PROFILE = {
    "ordering": "grouped",
    "cache_mode": None,
    "eviction": None,
    "drop_os_cache_between": False,
    "reset_cache_between": False,
    "summary": (
        "no profile: the Sirius config is used as given, iterations "
        "back-to-back per query"
    ),
}

CACHE_CONFIG_PATH = ("sirius", "executor", "scan_manager", "cache")
URING_CONFIG_PATH = ("sirius", "executor", "scan_manager", "uring")

# --pin parquet pins undecoded column chunks into the pinned file cache, so it
# needs a cache that keeps them: 'cucs' to have one at all, 'lru' because
# 'idle' drops a chunk the moment nothing is reading it, and a threshold of 1.0
# so the evictor only starts once the pool is genuinely full. Without these the
# pin populates the cache and the evictor empties it again.
PARQUET_PIN_CACHE = {
    "mode": "cucs",
    "eviction": "lru",
    "eviction_threshold_fraction": 1.0,
}

ENGINE_CHOICES = ("gpu", "cpu", "both")
PIN_CHOICES = ("none", "gpu", "host", "parquet")
DATA_SOURCE_CHOICES = ("parquet", "duckdb", "iceberg")
PRECMD_CHOICES = ("none", "nsys", "gdb")
TPCH_TABLES = (
    "customer",
    "lineitem",
    "nation",
    "orders",
    "part",
    "partsupp",
    "region",
    "supplier",
)

BUILD_PATH = os.environ.get("SIRIUS_BUILD_PATH", "sirius-duckdb/build/release")

EXTENSION_PATH = os.path.join(
    REPO_ROOT, BUILD_PATH, "extension/sirius/sirius.duckdb_extension"
)

DUCKDB_BIN = os.path.join(REPO_ROOT, BUILD_PATH, "duckdb")

S3_URI_PREFIX = "s3://"


def is_s3_source(source):
    """True when --input names an S3 prefix instead of a local directory."""
    return str(source).lower().startswith(S3_URI_PREFIX)


def _git_capture(args):
    try:
        out = subprocess.run(
            args,
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        return out or None
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None


def get_git_info():
    return _git_capture(["git", "rev-parse", "HEAD"]), _git_capture(
        ["git", "rev-parse", "--abbrev-ref", "HEAD"]
    )


def query_name(query):
    """Preserve TPC-H q<N> names and accept named benchmark queries."""
    return f"q{query}" if isinstance(query, int) else query


def setup_benchmark_dir(
    output_root,
    profile_label,
    iterations,
    engine,
    queries,
    config_path,
    pin,
    scale_factor,
    query_texts,
    name=None,
    precmd="none",
    data_source="parquet",
    duckdb_results_source=None,
    concurrency=1,
    concurrency_mode="identical",
    benchmark="tpch",
    uring_provider=None,
):
    """Create the benchmark output directory and return its paths.

    Layout:
      <output_root>/
        <benchmark_name>/
          config.yml         (copy of Sirius config, if provided)
          resolved_config.yaml  (what Sirius ran with, written by Sirius at startup)
          metadata.json
          queries/q<N>.sql           (effective query text)
          csv/runtimes.csv
          log_dir/                  (SIRIUS_LOG_DIR target)
          <engine>/q<N>/result.txt  (one repr(row) per line)
          sirius/q<N>/sirius.log    (post-run split of combined log)

    The benchmark dir is `<output_root>/tpch_<ts>_<profile>_<engine>_iter<N>`,
    with `name` appended when given -- a label narrows the directory down within
    a run's other output rather than replacing the parameters that identify it.
    """
    ts = datetime.now().strftime(
        "%Y%m%d_%H%M%S_%f"
        if benchmark != "tpch" or concurrency > 1 or concurrency_mode == "cooperative"
        else "%Y%m%d_%H%M%S"
    )
    benchmark_name = f"{benchmark}_{ts}_{profile_label}_{engine}_iter{iterations}"
    if concurrency > 1 or concurrency_mode == "cooperative":
        benchmark_name += f"_c{concurrency}"
    if concurrency_mode == "cooperative":
        benchmark_name += "_cooperative"
    if name:
        benchmark_name = f"{benchmark_name}_{name}"
    benchmark_dir = os.path.join(output_root, benchmark_name)
    # Query keys are process-local. Never append to another run's daily log.
    try:
        os.makedirs(benchmark_dir)
    except FileExistsError:
        benchmark_dir = tempfile.mkdtemp(prefix=benchmark_name + "_", dir=output_root)
    csv_dir = os.path.join(benchmark_dir, "csv")
    log_dir = os.path.join(benchmark_dir, "log_dir")
    os.makedirs(csv_dir, exist_ok=True)
    os.makedirs(log_dir, exist_ok=True)

    query_sql_dir = os.path.join(benchmark_dir, "queries")
    os.makedirs(query_sql_dir, exist_ok=True)
    for qnum in queries:
        with open(os.path.join(query_sql_dir, f"{query_name(qnum)}.sql"), "w") as f:
            f.write(query_texts[query_name(qnum)].rstrip().rstrip(";") + ";\n")

    runtime_csv = os.path.join(csv_dir, "runtimes.csv")

    if config_path and os.path.isfile(config_path):
        shutil.copy2(config_path, os.path.join(benchmark_dir, "config.yml"))

    commit, branch = get_git_info()
    metadata = {
        "benchmark": benchmark,
        "commit": commit,
        "branch_name": branch,
        "date": datetime.now().isoformat(timespec="seconds"),
        "profile": profile_label,
        "iterations": iterations,
        "engine": engine,
        "scale_factor": scale_factor,
        "data_source": data_source,
        "queries": [query_name(q) for q in queries],
        "pin": pin,
        "compression_plan_dir": PIN_COMPRESSION_PLAN_DIR,
        "precmd": precmd,
        # Keep this field while downstream report scripts migrate to `precmd`.
        "nsys_profile": precmd == "nsys",
        "runtime_file": os.path.relpath(runtime_csv, benchmark_dir),
        "duckdb_results_source": duckdb_results_source,
        "uring_provider": uring_provider,
    }
    with open(os.path.join(benchmark_dir, "metadata.json"), "w") as f:
        json.dump(metadata, f, indent=2)

    return benchmark_dir, runtime_csv, log_dir


VALIDATION_ABS_TOL = 1e-10

_RESULT_EVAL_GLOBALS = {
    "__builtins__": {},
    "Decimal": Decimal,
    # repr() uses module-qualified constructors such as datetime.date(...).
    "datetime": datetime_module,
    "date": date,
    "time": dtime,
    "timedelta": timedelta,
}


def _parse_result_row(line):
    return eval(line.strip(), _RESULT_EVAL_GLOBALS)  # noqa: S307


def _load_result_file(path):
    rows = []
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            rows.append(_parse_result_row(line))
    return rows


def _values_match(a, b, abs_tol):
    if isinstance(a, float) and isinstance(b, float):
        return math.isclose(a, b, rel_tol=0.0, abs_tol=abs_tol)
    return a == b


def _rows_match(a, b, abs_tol):
    if len(a) != len(b):
        return False
    return all(_values_match(av, bv, abs_tol) for av, bv in zip(a, b))


def parse_query_spec(spec):
    """Parse a query list spec like '1,3,6-10' into a list of ints. None → all."""
    if spec is None:
        return list(range(1, 23))
    nums = []
    for token in spec.split(","):
        token = token.strip()
        if not token:
            continue
        if "-" in token:
            lo, hi = token.split("-", 1)
            nums.extend(range(int(lo), int(hi) + 1))
        else:
            nums.append(int(token))
    return nums


def resolve_engine_modes(engine):
    if engine == "gpu":
        return [("sirius", True)]
    if engine == "cpu":
        return [("duckdb", False)]
    return [("duckdb", False), ("sirius", True)]


def is_s3_input(source):
    return urlsplit(source).scheme.lower() == "s3"


def _sql_literal(value):
    return "'" + value.replace("'", "''") + "'"


class S3Input:
    """Resolve an S3 TPC-H dataset and refresh its temporary DuckDB secrets.

    Boto3 uses the normal AWS credential chain, including an EC2 instance role.
    Frozen credentials are fetched again before each query so long benchmarks
    pick up role-credential rotation. No credential is written to benchmark files.
    """

    def __init__(self, source, session=None):
        uri = urlsplit(source)
        if uri.scheme.lower() != "s3" or not uri.netloc or uri.query or uri.fragment:
            raise ValueError("S3 --input must be s3://bucket/directory")
        self.bucket = uri.netloc
        self.prefix = uri.path.strip("/")
        self.scope = f"s3://{self.bucket}/{self.prefix + '/' if self.prefix else ''}"
        if session is None:
            try:
                import boto3
            except ImportError as exc:
                raise RuntimeError(
                    "S3 input requires boto3 in the Python environment"
                ) from exc
            session = boto3.session.Session()
        self.session = session
        if self.session.get_credentials() is None:
            raise RuntimeError(
                "No AWS credentials found for S3 input; attach an EC2 IAM role "
                "or configure the standard AWS credential chain"
            )

        # HeadBucket reports the bucket's region even when the EC2 instance is
        # in a different region. The us-east-1 client is only a bootstrap.
        bootstrap_region = self.session.region_name or "us-east-1"
        s3 = self.session.client("s3", region_name=bootstrap_region)
        try:
            response = s3.head_bucket(Bucket=self.bucket)
        except Exception as exc:
            response = getattr(exc, "response", {})
            headers = response.get("ResponseMetadata", {}).get("HTTPHeaders", {})
            if not headers.get("x-amz-bucket-region"):
                raise RuntimeError(
                    f"Could not determine region for S3 bucket {self.bucket!r}"
                ) from exc
        headers = response.get("ResponseMetadata", {}).get("HTTPHeaders", {})
        self.region = headers.get("x-amz-bucket-region") or bootstrap_region

        s3 = self.session.client("s3", region_name=self.region)
        prefix = self.prefix + "/" if self.prefix else ""
        self.keys = [
            item["Key"]
            for page in s3.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=prefix
            )
            for item in page.get("Contents", [])
            if item["Key"].endswith(".parquet")
        ]
        self.files = {table: self._table_files(table) for table in TPCH_TABLES}
        for table, files in self.files.items():
            if not files:
                raise FileNotFoundError(
                    f"No parquet files found for table {table!r} under {self.scope}"
                )

    def _table_files(self, table):
        prefix = self.prefix + "/" if self.prefix else ""
        single = prefix + table + ".parquet"
        numbered = prefix + table + "_"
        subdir = prefix + table + "/"
        keys = [
            key
            for key in self.keys
            if key == single
            or (key.startswith(numbered) and "/" not in key[len(numbered) :])
            or (key.startswith(subdir) and "/" not in key[len(subdir) :])
        ]
        return [f"s3://{self.bucket}/{key}" for key in sorted(keys)]

    def refresh_secret(self, con, use_gpu):
        credentials = self.session.get_credentials()
        if credentials is None:
            raise RuntimeError("AWS credentials are no longer available")
        frozen = credentials.get_frozen_credentials()
        if not frozen.access_key or not frozen.secret_key:
            raise RuntimeError("AWS credential chain returned incomplete credentials")
        secret_type = "SIRIUS_S3" if use_gpu else "S3"
        secret_name = "sirius_benchmark_s3" if use_gpu else "duckdb_benchmark_s3"
        sql = (
            f"CREATE OR REPLACE SECRET {secret_name} "
            f"(TYPE {secret_type}, PROVIDER CONFIG, SCOPE ?, "
            "KEY_ID ?, SECRET ?, REGION ?, URL_STYLE 'path'"
        )
        values = [self.scope, frozen.access_key, frozen.secret_key, self.region]
        if frozen.token:
            sql += ", SESSION_TOKEN ?"
            values.append(frozen.token)
        con.execute(sql + ")", values)

    def pin_globs(self):
        """Derive one precise remote pin glob per table from the discovered keys."""
        if hasattr(self, "_pin_globs"):
            return self._pin_globs
        key_prefix = self.prefix + "/" if self.prefix else ""
        result = {}
        for table, files in self.files.items():
            keys = {uri[len(f"s3://{self.bucket}/") :] for uri in files}
            single = key_prefix + table + ".parquet"
            numbered_prefix = key_prefix + table + "_"
            subdir_prefix = key_prefix + table + "/"
            subdir = {key for key in keys if key.startswith(subdir_prefix)}
            same_dir = keys - subdir
            if subdir and same_dir:
                raise RuntimeError(
                    f"Cannot pin mixed S3 layouts for table {table!r} under {self.scope}"
                )
            if subdir:
                pattern = subdir_prefix + "*.parquet"
            elif keys == {single}:
                pattern = single
            elif single not in keys:
                pattern = numbered_prefix + "*.parquet"
            else:
                pattern = key_prefix + table + "*.parquet"
                broad = {
                    key
                    for key in self.keys
                    if key.startswith(key_prefix + table)
                    and "/" not in key[len(key_prefix) :]
                }
                if broad != keys:
                    raise RuntimeError(
                        f"Cannot form one precise S3 pin glob for table {table!r} "
                        f"under {self.scope}"
                    )
            result[table] = f"s3://{self.bucket}/{pattern}"
        self._pin_globs = result
        return result


DEFAULT_OUTPUT_ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output")

# Set from --compression-plan-dir in main(); when set, every Sirius connection
# points pin_table at those plan files. Whether pins are compressed at all is the
# engine's setting (pin_table_compression, on by default).
PIN_COMPRESSION_PLAN_DIR = None
# SQL file that attaches the Iceberg catalog for --data-source iceberg. Never logged.
CATALOG_SETUP_PATH = None


def _load_yaml(path):
    """Parse a YAML file. Imported locally: PyYAML is in the repo-root pixi env,
    not test/performance's own, so a module-scope import would break every
    other invocation."""
    try:
        import yaml
    except ImportError as exc:  # pragma: no cover - environment problem
        raise SystemExit(
            "--profile needs PyYAML to derive the effective Sirius config from "
            f"{path!r}. Run this script from the repo root via "
            "`pixi run python test/performance/performance_test.py ...`."
        ) from exc
    with open(path) as f:
        return yaml.safe_load(f) or {}


def _dump_yaml(doc, path):
    import yaml

    with open(path, "w") as f:
        yaml.safe_dump(doc, f, default_flow_style=False, sort_keys=False)


def _dig(doc, keys):
    """Nested mapping lookup; None if any level is missing or not a dict."""
    node = doc
    for k in keys:
        if not isinstance(node, dict) or k not in node:
            return None
        node = node[k]
    return node


def _plant(doc, keys, values):
    """Create the nested mapping path if needed and merge `values` into it."""
    node = doc
    for k in keys:
        child = node.get(k)
        if not isinstance(child, dict):
            child = {}
            node[k] = child
        node = child
    node.update(values)
    return node


def check_profile_sanity(
    profile_name, overrides, config_path, engine, pin, source=None, uring_overrides=None
):
    """Validate the run's inputs before anything runs.

    Every check here catches a mistake that would otherwise yield a plausible
    number rather than an error.
    """
    profile = PROFILES[profile_name] if profile_name is not None else DEFAULT_PROFILE
    label = f"--profile {profile_name}" if profile_name is not None else f"--pin {pin}"
    problems = []
    warnings = []

    if config_path:
        if not os.path.isfile(config_path):
            problems.append(f"config file not found: {config_path}")
        else:
            try:
                doc = _load_yaml(config_path)
            except SystemExit:
                raise
            except Exception as exc:
                problems.append(f"could not parse config {config_path}: {exc}")
                doc = None
            if doc is not None and not isinstance(doc, dict):
                problems.append(f"config {config_path} is not a YAML mapping")
            elif doc is not None:
                # Say overrides out loud: a run that quietly ignored the file
                # is how two results become incomparable for reasons nobody can
                # reconstruct later.
                existing = _dig(doc, CACHE_CONFIG_PATH) or {}
                for key, wanted in overrides.items():
                    have = existing.get(key)
                    if have is not None and have != wanted:
                        warnings.append(
                            f"config sets cache.{key}={have!r}; "
                            f"{label} overrides it to {wanted!r}"
                        )
                existing_uring = _dig(doc, URING_CONFIG_PATH) or {}
                for key, wanted in (uring_overrides or {}).items():
                    have = existing_uring.get(key)
                    if have is not None and have != wanted:
                        warnings.append(
                            f"config sets uring.{key}={have!r}; "
                            f"--uring-provider overrides it to {wanted!r}"
                        )
    else:
        warnings.append(
            "no Sirius config given (--config / $SIRIUS_CONFIG_FILE); the cache "
            f"settings for {label} will be written into a generated config over "
            "Sirius defaults"
        )

    if profile["reset_cache_between"] and engine == "cpu":
        warnings.append(
            f"--profile {profile_name} resets Sirius's cache between runs, which "
            "does nothing for --engine cpu"
        )

    if pin == "parquet" and engine == "cpu":
        problems.append("--pin parquet is Sirius-only; it cannot serve --engine cpu")

    if pin != "none" and pin != "parquet" and profile_name == "cold":
        warnings.append(
            "--pin keeps table data resident on the GPU, which is not something "
            "--profile cold flushes; the scan is cold but the pinned columns "
            "are not"
        )

    for w in warnings:
        log(f"  WARNING: {w}")
    if problems:
        raise SystemExit("profile sanity check failed:\n  - " + "\n  - ".join(problems))


def cache_overrides_for(profile_name, pin):
    """The cache settings this run needs, or {} to leave the config alone.

    Both inputs can ask for settings and --pin parquet wins where they disagree:
    a pin the evictor immediately undoes is not a pin, whereas a profile
    whose eviction policy shifted still measures something coherent.
    """
    overrides = {}
    if profile_name is not None:
        profile = PROFILES[profile_name]
        # A None value means "override nothing" for that key, so the user's
        # config (or the Sirius default when unset) is left in place.
        if profile["cache_mode"] is not None:
            overrides["mode"] = profile["cache_mode"]
        if profile["eviction"] is not None:
            overrides["eviction"] = profile["eviction"]
    if pin == "parquet":
        for key, value in PARQUET_PIN_CACHE.items():
            if key in overrides and overrides[key] != value:
                log(
                    f"  WARNING: --profile {profile_name} wants cache.{key}="
                    f"{overrides[key]!r}, but --pin parquet requires {value!r}; "
                    "using the pin's value"
                )
            overrides[key] = value
    return overrides


def derive_profile_config(overrides, config_path, benchmark_dir, uring_overrides=None):
    """Write the config this run will actually use and return its path.

    The user's file is the base and only the profile's cache / uring settings are
    planted over it, so everything else survives untouched. Written beside the
    results as `effective_config.yml`; the original stays as `config.yml`.
    """
    doc = _load_yaml(config_path) if config_path and os.path.isfile(config_path) else {}
    if not isinstance(doc, dict):
        doc = {}

    if overrides:
        _plant(doc, CACHE_CONFIG_PATH, overrides)
    if uring_overrides:
        _plant(doc, URING_CONFIG_PATH, uring_overrides)

    effective_path = os.path.join(benchmark_dir, "effective_config.yml")
    _dump_yaml(doc, effective_path)
    parts = [f"cache.{k}={v}" for k, v in (overrides or {}).items()]
    parts.extend(f"uring.{k}={v}" for k, v in (uring_overrides or {}).items())
    log(f"  {' '.join(parts)} -> {effective_path}")
    return effective_path


def drop_os_cache(source, data_source="parquet", workload=None):
    """Evict the benchmark data files from the OS page cache.

    Uses posix_fadvise(DONTNEED) per data file instead of writing to
    /proc/sys/vm/drop_caches, so no sudo is needed. Unlike drop_caches this
    only covers the benchmark's own files (not dentries/inodes or unrelated
    cached files), and filesystems that ignore the hint will stay warm.
    """
    if is_s3_input(source) or data_source == "iceberg":
        log(
            "Skipping OS cache drop for remote input (remote objects are not local files)"
        )
        return

    if workload is not None:
        files = workload.input_files()
    elif data_source == "duckdb":
        files = [source]
    else:
        files = []
        for table in TPCH_TABLES:
            files.extend(_resolve_parquet_files(source, table))

    os.sync()
    evicted = 0
    for path in files:
        try:
            with open(path, "rb") as f:
                size = os.fstat(f.fileno()).st_size
                os.posix_fadvise(f.fileno(), 0, size, os.POSIX_FADV_DONTNEED)
                evicted += 1
        except OSError as e:
            log(f"WARNING: fadvise({path}): {e}")
    log(f"posix_fadvise(DONTNEED) applied to {evicted}/{len(files)} file(s)")
    if files and evicted < len(files):
        raise RuntimeError(
            f"drop_os_cache only evicted {evicted}/{len(files)} local input file(s)"
        )


def _resolve_parquet_files(parquet_dir, table, s3_input=None):
    if s3_input is not None:
        return s3_input.files[table]
    candidates = []
    for pattern in (
        os.path.join(parquet_dir, f"{table}.parquet"),
        os.path.join(parquet_dir, f"{table}_*.parquet"),
        os.path.join(parquet_dir, table, "*.parquet"),
    ):
        candidates.extend(sorted(glob.glob(pattern)))
    return candidates


def _build_views_sql(parquet_dir, s3_input=None):
    """Return CREATE OR REPLACE VIEW SQL for the 8 TPC-H tables.

    Each statement is terminated with `;\n`. Raises FileNotFoundError if any
    table has no parquet files in `parquet_dir`.

    With S3Input, Boto3 discovers exact object keys and the view body lists
    those keys. This works for both Sirius and DuckDB's CPU httpfs baseline.
    """
    if is_s3_source(parquet_dir) and s3_input is None:
        root = str(parquet_dir).rstrip("/")
        return (
            "\n".join(
                f"CREATE OR REPLACE VIEW {table} AS SELECT * FROM "
                f"read_parquet('{root}/{table}/*.parquet');"
                for table in TPCH_TABLES
            )
            + "\n"
        )

    parts = []
    for table in TPCH_TABLES:
        files = _resolve_parquet_files(parquet_dir, table, s3_input)
        if not files:
            raise FileNotFoundError(
                f"No parquet files found for table '{table}' in {parquet_dir}"
            )
        file_list = ",".join(_sql_literal(f) for f in files)
        parts.append(
            f"CREATE OR REPLACE VIEW {table} AS SELECT * FROM read_parquet([{file_list}]);"
        )
    return "\n".join(parts) + "\n"


def _build_catalog_views_sql(schema):
    """Return CREATE OR REPLACE VIEW SQL over the 8 TPC-H tables of an attached catalog schema."""
    return "".join(
        f"CREATE OR REPLACE VIEW {table} AS SELECT * FROM {schema}.{table};\n"
        for table in TPCH_TABLES
    )


def _run_catalog_setup(con):
    """Run the statements of CATALOG_SETUP_PATH on @p con, in order.

    The file holds credentials, and a DuckDB error quotes the statement it
    failed on. A failure is therefore reported by position and error class
    only, with the DuckDB error dropped rather than chained.
    """
    with open(CATALOG_SETUP_PATH) as f:
        text = f.read()
    withheld = "the DuckDB error is withheld because it quotes the file, which holds credentials"
    try:
        # DuckDB splits the file: a ';' inside a quoted value or a comment
        # ends no statement.
        statements = con.extract_statements(text)
    except duckdb.Error as error:
        raise RuntimeError(
            f"{CATALOG_SETUP_PATH} does not parse ({type(error).__name__}); {withheld}"
        ) from None
    for index, statement in enumerate(statements, start=1):
        try:
            con.execute(statement).fetchall()
        except duckdb.Error as error:
            raise RuntimeError(
                f"{CATALOG_SETUP_PATH}: statement {index} of {len(statements)} failed "
                f"({type(error).__name__}); {withheld}"
            ) from None


def open_connection(
    source, gpu_execution=False, data_source="parquet", s3_input=None, workload=None
):
    """Open a DuckDB connection over the benchmark source, optionally LOAD Sirius.

    parquet: in-memory DB with CREATE VIEW ... read_parquet over the directory.
    duckdb:  open the .duckdb file directly (read-only); its native TPC-H tables
             are already present in the `main` schema, so no views are registered.
             Read-only avoids write locks / accidental WAL and is correct for a
             read-only benchmark; it mirrors how run_tpch_duckdb.sh opens the file.
    iceberg: `source` is the catalog.schema of an Iceberg REST catalog. The SQL in
             CATALOG_SETUP_PATH attaches it on every connection, before Sirius is
             loaded; httpfs supplies the catalog client, and Sirius still reads the
             s3:// bytes itself.
    """
    config = {"allow_unsigned_extensions": "true"}
    s3_source = data_source != "duckdb" and is_s3_source(source)
    if s3_source and gpu_execution:
        # s3:// must resolve through Sirius's own sirius_httpfs, not DuckDB's
        # httpfs (which would autoload on the first s3:// bind and then serve the
        # scan on the CPU with its own credential chain, bypassing Sirius).
        config["autoinstall_known_extensions"] = "false"
        config["autoload_known_extensions"] = "false"

    if data_source == "duckdb":
        log(f"Opening DuckDB database file {source} (read-only)")
        con = duckdb.connect(source, read_only=True, config=config)
    else:
        if data_source == "iceberg":
            log(f"Opening DuckDB connection for the Iceberg catalog schema {source}")
        else:
            log(f"Opening DuckDB connection over parquet dir {source}")
        con = duckdb.connect(
            workload.database(gpu_execution) if workload else ":memory:", config=config
        )

    if workload is not None:
        workload.connection = con
    try:
        return _configure_connection(
            con, source, gpu_execution, data_source, s3_input, workload
        )
    except BaseException:
        if workload is not None:
            workload.close_connection(con)
        else:
            con.close()
        raise


def _configure_connection(con, source, gpu_execution, data_source, s3_input, workload):
    """Configure a connection; the caller closes it if any setup fails."""

    if data_source == "iceberg":
        # The setup file holds credentials and Sirius logs statement text, so
        # run it before Sirius is loaded.
        for extension in ("httpfs", "avro", "iceberg"):
            con.execute(f"LOAD {extension}")
        _run_catalog_setup(con)

    # Load Sirius before registering S3 views. GPU execution stays on while the
    # views bind: sirius_httpfs serves S3 only under gpu_execution=true.
    if gpu_execution:
        log(f"Loading Sirius extension from {EXTENSION_PATH}")
        con.execute(f"LOAD {_sql_literal(EXTENSION_PATH)}")
        log("Sirius extension loaded")
        if workload is not None:
            con.execute("SET enable_duckdb_fallback = false")
    elif s3_input is not None:
        con.execute("LOAD httpfs")

    if s3_input is not None:
        s3_input.refresh_secret(con, gpu_execution)

    if data_source == "iceberg":
        log(f"Registering TPC-H views over catalog schema {source}")
        _execute_multi(con, _build_catalog_views_sql(source))
    elif data_source != "duckdb":
        log("Registering benchmark parquet views")
        views_sql = (
            workload.views_sql() if workload else _build_views_sql(source, s3_input)
        )
        for stmt in views_sql.split(";\n"):
            stmt = stmt.strip()
            if not stmt:
                continue
            con.execute(stmt)
        log("All benchmark views registered")
    if gpu_execution:
        if PIN_COMPRESSION_PLAN_DIR:
            log(f"Simpatico pin compression plans: {PIN_COMPRESSION_PLAN_DIR}")
            con.execute(
                "SET pin_table_input_compression_plan_dir = "
                f"{_sql_literal(PIN_COMPRESSION_PLAN_DIR)};"
            )
        pre_sql = os.environ.get("SIRIUS_PRE_SQL", "")
        if pre_sql:
            log(f"Executing SIRIUS_PRE_SQL: {pre_sql}")
            _execute_multi(con, pre_sql)
    return con


def _execute_multi(con, sql):
    """Execute a multi-statement SQL string, splitting on ';' and consuming any rows."""
    for stmt in sql.split(";"):
        stmt = stmt.strip()
        if not stmt:
            continue
        con.execute(stmt).fetchall()


def time_query(
    con,
    qnum,
    query_sql,
    use_gpu,
    profile_path=None,
    workload=None,
    result_format="rows",
):
    engine_label = "GPU/sirius" if use_gpu else "CPU/duckdb"
    if use_gpu:
        log("  SET gpu_execution = true (GPU/sirius)")
        con.execute("SET gpu_execution = true;")
        con.execute("SET enable_duckdb_fallback = false")
    elif profile_path is not None:
        # DuckDB CPU profiling: emit a per-operator JSON profile for the next
        # query. 'detailed' mode includes the physical operator tree (with
        # operator_timing / operator_cardinality) plus planner/optimizer phase
        # timings. NOTE: profiling adds overhead, so the runtime_s recorded for
        # profiled CPU runs is slightly inflated vs an unprofiled baseline.
        log(f"  Enabling DuckDB JSON profiling -> {profile_path}")
        con.execute("PRAGMA enable_profiling='json';")
        con.execute("PRAGMA profiling_mode='detailed';")
        con.execute(f"PRAGMA profiling_output='{profile_path}';")
    log(f"  Executing {query_name(qnum)} on {engine_label}…")
    # Time con.execute() only: it plans and runs the query to completion and materializes the
    # result inside DuckDB. The rows for result.txt are fetched afterwards, because converting a
    # large result into Python objects (Q11 at SF1000 returns ~937K rows) costs far more than
    # executing the query and is not engine time. Both the DuckDB 1.5 and the v2 Python clients
    # support execute() + fetchall(); the v2 client has no Arrow export on execute() results.
    start = time.perf_counter()
    if workload is not None:
        from scale_bench import GRAPH_QUERIES

        if qnum in GRAPH_QUERIES:
            source_sql = workload.run_graph(con, qnum, use_gpu)
            query_sql = workload.result_sql(qnum, result_format, source_sql)
    result = con.execute(query_sql)
    elapsed = time.perf_counter() - start
    rows = result.fetchall()
    if workload is not None and profile_path is not None and not use_gpu:
        # Untimed graph checks must not overwrite the final timed statement's
        # CPU profile. An iterative workload's profile covers that statement,
        # whereas runtime_s includes the preceding materialization steps too.
        con.execute("PRAGMA disable_profiling;")
    log(f"  {query_name(qnum)} executed in {elapsed:.4f}s, fetched {len(rows)} rows")
    return elapsed, rows


def _query_dir(benchmark_dir, engine_name, qnum):
    qdir = os.path.join(benchmark_dir, engine_name, query_name(qnum))
    os.makedirs(qdir, exist_ok=True)
    return qdir


def _write_result(benchmark_dir, engine_name, qnum, rows, iteration=None):
    qdir = _query_dir(benchmark_dir, engine_name, qnum)
    path = os.path.join(qdir, "result.txt")
    if iteration is not None:
        iter_dir = os.path.join(qdir, f"iter_{iteration}")
        os.makedirs(iter_dir, exist_ok=True)
        path = os.path.join(iter_dir, "result.txt")
    with open(path, "w") as f:
        for row in rows:
            f.write(repr(row) + "\n")
    if iteration is not None:
        shutil.copyfile(path, os.path.join(qdir, "result.txt"))


class RuntimeCsv:
    """The runtimes.csv writer, which also totals what it writes.

    After the per-query rows it emits one TOTAL row per (engine, iteration) --
    the number you actually compare between runs. NaN runtimes (a query that
    failed or timed out) are left out rather than poisoning the total to NaN,
    so a total is logged with the count it covers whenever that is short of the
    queries asked for.
    """

    def __init__(self, writer, expected_queries):
        self._writer = writer
        self._expected = expected_queries
        self._totals = {}

    def writerow(self, row):
        self._writer.writerow(row)

    def record(self, name, qnum, it, runtime):
        self.writerow([name, query_name(qnum), it, f"{runtime:.6f}"])
        log(f"[{name}] {query_name(qnum)} iter{it}: {runtime:.4f}s")
        if math.isfinite(runtime):
            total, n = self._totals.get((name, it), (0.0, 0))
            self._totals[(name, it)] = (total + runtime, n + 1)

    def write_totals(self):
        for (name, it), (total, n) in sorted(self._totals.items()):
            self.writerow([name, "TOTAL", it, f"{total:.6f}"])
            short = "" if n == self._expected else f" ({n}/{self._expected} queries)"
            log(f"[{name}] TOTAL iter{it}: {total:.4f}s{short}")


def _run_one(
    writer,
    con,
    name,
    qnum,
    it,
    use_gpu,
    benchmark_dir,
    query_texts,
    duckdb_profiling=False,
    s3_input=None,
):
    workload = getattr(writer, "workload", None)
    result_format = getattr(writer, "result_format", "rows")
    query_sql = query_texts[query_name(qnum)]
    if workload is not None and qnum in workload.query_metadata:
        query_sql = workload.result_sql(qnum, result_format, query_sql)
    if s3_input is not None:
        s3_input.refresh_secret(con, use_gpu)
    profile_path = None
    if duckdb_profiling and not use_gpu:
        # Write one JSON profile per (query, iteration) so no iteration overwrites
        # another. The comparison tooling can select whichever iteration it wants.
        profile_path = os.path.join(
            _query_dir(benchmark_dir, name, qnum), f"profile_iter{it}.json"
        )
    if getattr(writer, "result_format", "rows") == "parquet":
        directory = os.path.join(
            _query_dir(benchmark_dir, name, qnum), f"parquet_iter{it}"
        )
        if os.path.lexists(directory):
            raise RuntimeError(f"Export directory already exists: {directory}")
        setup, copy_sql, cleanup = copy_statements(
            con, query_sql, directory, writer.parquet_compression
        )
        with open(directory + ".sql", "w") as saved_sql:
            saved_sql.write(copy_sql + "\n")
        for statement in setup:
            con.execute(statement)
        try:
            if use_gpu:
                # Never label a CPU fallback as a GPU Parquet benchmark.
                con.execute("SET enable_duckdb_fallback = false")
            elapsed, rows = time_query(
                con, qnum, copy_sql, use_gpu, profile_path=profile_path
            )
        finally:
            for statement in cleanup:
                con.execute(statement)
        # Readback is outside query/export timing and must use the CPU reader.
        if use_gpu:
            con.execute("SET gpu_execution = false")
        metadata = export_metadata(
            con, directory, rows, writer.parquet_compression, require_gpu=use_gpu
        )
        log(f"  Parquet output: {metadata}")
        writer.record(name, qnum, it, elapsed)
        return
    elapsed, rows = time_query(
        con,
        qnum,
        query_sql,
        use_gpu,
        profile_path=profile_path,
        **({"workload": workload, "result_format": result_format} if workload else {}),
    )
    writer.record(name, qnum, it, elapsed)
    _write_result(benchmark_dir, name, qnum, rows, iteration=it)
    if workload is not None:
        from scale_bench import GRAPH_QUERIES

        metadata = dict(workload.query_metadata.get(qnum, {}))
        if qnum in GRAPH_QUERIES:
            metadata["invariants"] = workload.check_graph(con, qnum, use_gpu)
        path = Path(_query_dir(benchmark_dir, name, qnum)) / f"metadata_iter{it}.json"
        path.write_text(json.dumps(metadata, indent=2) + "\n")
        workload._save_metadata()


def _run_one_or_record(
    keep_going,
    writer,
    con,
    name,
    qnum,
    it,
    use_gpu,
    benchmark_dir,
    query_texts,
    duckdb_profiling,
    s3_input,
):
    """_run_one; under --keep-going a failure is recorded as NaN and reported as False."""
    run_args = (writer, con, name, qnum, it, use_gpu, benchmark_dir, query_texts)
    if not keep_going:
        _run_one(*run_args, duckdb_profiling, s3_input)
        return True
    try:
        _run_one(*run_args, duckdb_profiling, s3_input)
        return True
    except Exception as exc:
        _record_failure(writer, benchmark_dir, name, qnum, it, exc)
        return False


def _is_interrupt(exc):
    """DuckDB turns Ctrl-C during a query into RuntimeError("Query interrupted")."""
    return isinstance(exc, duckdb.InterruptException) or (
        type(exc) is RuntimeError and str(exc) == "Query interrupted"
    )


def _record_failure(writer, benchmark_dir, name, qnum, it, exc, stage="query"):
    if _is_interrupt(exc):
        raise exc
    writer.failures = getattr(writer, "failures", 0) + 1
    message = " ".join(str(exc).split())
    log(f"  {query_name(qnum)} iter{it} {stage} FAILED on {name}: {message[:500]}")
    writer.record(name, qnum, it, float("nan"))
    error_path = os.path.join(_query_dir(benchmark_dir, name, qnum), "error.txt")
    with open(error_path, "a") as f:
        f.write(f"iter{it} {stage}: {type(exc).__name__}: {message}\n")


def _pin_sql(writer, qnum, source, data_source, s3_input):
    workload = getattr(writer, "workload", None)
    if workload is not None and hasattr(workload, "pin_sql"):
        return workload.pin_sql(qnum)
    return emit_pin(
        qnum, source, data_source, s3_input.pin_globs() if s3_input else None
    )


def _unpin_sql(writer, qnum):
    workload = getattr(writer, "workload", None)
    if workload is not None and hasattr(workload, "unpin_sql"):
        return workload.unpin_sql(qnum)
    return emit_unpin(qnum)


def _pin_all_sql(writer, source, data_source, s3_input):
    workload = getattr(writer, "workload", None)
    if workload is not None and hasattr(workload, "pin_all_sql"):
        return workload.pin_all_sql()
    return emit_pin_all(source, data_source, s3_input.pin_globs() if s3_input else None)


def _unpin_all_sql(writer):
    workload = getattr(writer, "workload", None)
    if workload is not None and hasattr(workload, "unpin_all_sql"):
        return workload.unpin_all_sql()
    return emit_unpin_all()


def _flush_between_runs(con, profile, use_gpu, source, data_source, workload=None):
    """Flush whatever this profile wants gone before a query run, including the
    first -- otherwise the first run would be the odd one out."""
    if profile["drop_os_cache_between"]:
        log("  Dropping OS page cache")
        drop_os_cache(
            source, data_source, **({"workload": workload} if workload else {})
        )
    if profile["reset_cache_between"] and use_gpu:
        # Sirius's own prefetching cache survives an OS cache drop -- it holds
        # its chunks in pinned host memory, not the page cache -- so a cold run
        # has to ask the engine to let go of them too.
        log("  Resetting Sirius prefetching cache")
        con.execute("CALL reset_sirius_cache();").fetchall()


def run_grouped(
    source,
    queries,
    engine_modes,
    iterations,
    writer,
    *,
    benchmark_dir,
    pin,
    profile,
    query_texts,
    data_source="parquet",
    duckdb_profiling=False,
    pin_after_iteration=0,
    s3_input=None,
    keep_going=False,
):
    """Per-query iterations back-to-back; one connection per engine. Pin per query.

    pin_after_iteration leading iterations run unpinned before pinning starts.

    profile['drop_scope'] places the cache flush: 'run' flushes before every
    query run (isolated), 'group' flushes once before each query's iteration
    block (grouped). Defaults to 'run' so existing profiles are
    unchanged.
    """
    drop_scope = profile.get("drop_scope", "run")
    log(
        "Ordering 'grouped': single connection per engine, "
        f"iterations back-to-back per query (drop_scope={drop_scope})"
    )
    pin_enabled = pin != "none"
    for name, use_gpu in engine_modes:
        con = open_connection(
            source,
            gpu_execution=use_gpu,
            data_source=data_source,
            s3_input=s3_input,
            workload=getattr(writer, "workload", None),
        )
        try:
            for qnum in queries:
                pinned = False
                if drop_scope == "group":
                    log(f"--- {query_name(qnum)} group flush engine={name} ---")
                    _flush_between_runs(
                        con,
                        profile,
                        use_gpu,
                        source,
                        data_source,
                        getattr(writer, "workload", None),
                    )
                try:
                    for it in range(iterations):
                        if (
                            pin_enabled
                            and use_gpu
                            and not pinned
                            and it >= pin_after_iteration
                        ):
                            log(
                                f"  Pinning tables for {query_name(qnum)} (from iter{it})"
                            )
                            pinned = True
                            try:
                                _execute_multi(
                                    con,
                                    _pin_sql(
                                        writer, qnum, source, data_source, s3_input
                                    ),
                                )
                            except Exception as exc:
                                if not keep_going:
                                    raise
                                _record_failure(
                                    writer, benchmark_dir, name, qnum, it, exc, "pin"
                                )
                                break
                        log(f"--- {query_name(qnum)} iter{it} engine={name} ---")
                        if drop_scope == "run":
                            _flush_between_runs(
                                con,
                                profile,
                                use_gpu,
                                source,
                                data_source,
                                getattr(writer, "workload", None),
                            )
                        if not _run_one_or_record(
                            keep_going,
                            writer,
                            con,
                            name,
                            qnum,
                            it,
                            use_gpu,
                            benchmark_dir,
                            query_texts,
                            duckdb_profiling,
                            s3_input,
                        ):
                            break
                finally:
                    if pinned:
                        log(f"  Unpinning tables for {query_name(qnum)}")
                        try:
                            _execute_multi(con, _unpin_sql(writer, qnum))
                        except Exception as exc:
                            if not keep_going or _is_interrupt(exc):
                                raise
                            log(f"  WARNING: unpin after {query_name(qnum)}: {exc}")
        finally:
            log("Closing connection")
            workload = getattr(writer, "workload", None)
            if workload is not None:
                workload.close_connection(con)
            else:
                con.close()


def run_sequential(
    source,
    queries,
    engine_modes,
    iterations,
    writer,
    *,
    benchmark_dir,
    pin,
    profile,
    query_texts,
    data_source="parquet",
    duckdb_profiling=False,
    pin_after_iteration=0,
    s3_input=None,
    keep_going=False,
):
    """Round-robin iterations; one connection per engine. Single union-pin at session start.

    profile['drop_scope'] places the cache flush: 'iteration' flushes once at
    the start of each round-robin pass (sequential), 'run' flushes before every
    query run. Defaults to 'run' so existing profiles are unchanged.
    """
    drop_scope = profile.get("drop_scope", "run")
    log(
        "Ordering 'sequential': single connection per engine, round-robin "
        f"iterations (drop_scope={drop_scope})"
    )
    pin_enabled = pin != "none"
    for name, use_gpu in engine_modes:
        con = open_connection(
            source,
            gpu_execution=use_gpu,
            data_source=data_source,
            s3_input=s3_input,
            workload=getattr(writer, "workload", None),
        )
        failed = set()
        try:
            pinned = False
            try:
                for it in range(iterations):
                    if (
                        pin_enabled
                        and use_gpu
                        and not pinned
                        and it >= pin_after_iteration
                    ):
                        log(f"  Union-pinning all referenced tables (from iter{it})")
                        _execute_multi(
                            con, _pin_all_sql(writer, source, data_source, s3_input)
                        )
                        pinned = True
                    if drop_scope == "iteration":
                        log(f"--- iter{it} flush engine={name} ---")
                        _flush_between_runs(
                            con,
                            profile,
                            use_gpu,
                            source,
                            data_source,
                            getattr(writer, "workload", None),
                        )
                    for qnum in queries:
                        if qnum in failed:
                            continue
                        log(f"--- {query_name(qnum)} iter{it} engine={name} ---")
                        if drop_scope == "run":
                            _flush_between_runs(
                                con,
                                profile,
                                use_gpu,
                                source,
                                data_source,
                                getattr(writer, "workload", None),
                            )
                        if not _run_one_or_record(
                            keep_going,
                            writer,
                            con,
                            name,
                            qnum,
                            it,
                            use_gpu,
                            benchmark_dir,
                            query_texts,
                            duckdb_profiling,
                            s3_input,
                        ):
                            failed.add(qnum)
            finally:
                if pinned:
                    log("  Union-unpinning all referenced tables")
                    _execute_multi(con, _unpin_all_sql(writer))
        finally:
            log("Closing connection")
            workload = getattr(writer, "workload", None)
            if workload is not None:
                workload.close_connection(con)
            else:
                con.close()


# Keyed by a profile's "ordering", not by a user-facing choice --
# `--profile` picks the profile and the profile picks the in-process runner.
RUNNERS = {
    "grouped": run_grouped,
    "sequential": run_sequential,
}


def _precmd_export_path(qdir, iteration):
    directory = Path(qdir).absolute() / f"parquet_iter{iteration}"
    if os.path.lexists(directory):
        raise RuntimeError(f"Export directory already exists: {directory}")
    return directory


def _inspect_precmd_exports(qdir, iterations, compression):
    # All subprocess/capture timing has ended. Read only local Parquet footers.
    with duckdb.connect() as con:
        for iteration in range(iterations):
            export_metadata(
                con,
                Path(qdir) / f"parquet_iter{iteration}",
                None,
                compression,
                require_gpu=True,
            )


def _build_precmd_temp_sql(
    qnum,
    query_sql,
    source,
    iterations,
    pin,
    qdir,
    precmd,
    data_source="parquet",
    result_format="rows",
    parquet_compression="snappy",
):
    """Write the DuckDB SQL script for one external pre-command invocation.

    Both runners emit identical iteration timings. Nsight additionally brackets
    the query iterations with the cudaProfilerApi capture range; GDB runs the
    same SQL without profiler control calls.
    """
    sql_path = os.path.join(qdir, f"{precmd}.sql")
    timing_path = os.path.join(qdir, "timings.csv")

    # Load before timing; scaffolding stays on DuckDB's CPU execution path.
    extension = EXTENSION_PATH.replace("'", "''")
    parts = [
        f"LOAD '{extension}';",
        "SET gpu_execution = false;",
        "CREATE TEMP TABLE _timings (seq INTEGER, step VARCHAR, ts TIMESTAMP);",
        "INSERT INTO _timings VALUES (0, 'start', current_timestamp);",
    ]
    # parquet registers views over the directory; duckdb opens the .duckdb file
    # directly (its native tables are already present), so no view scaffolding is
    # needed. The 'views' timing marker is kept either way so timings.csv parsing
    # (which skips one 'views' row) stays uniform across sources.
    if data_source != "duckdb":
        parts.append(_build_views_sql(source).rstrip("\n"))
    parts.append("INSERT INTO _timings VALUES (1, 'views', current_timestamp);")

    if pin != "none" and PIN_COMPRESSION_PLAN_DIR:
        parts.append(
            "SET pin_table_input_compression_plan_dir = "
            f"{_sql_literal(PIN_COMPRESSION_PLAN_DIR)};"
        )

    pre_sql = os.environ.get("SIRIUS_PRE_SQL", "").strip()
    if pre_sql:
        parts.append(pre_sql.rstrip(";") + ";")

    if pin != "none":
        parts.append(emit_pin(qnum, source, data_source))

    parts.append("SET gpu_execution = true;")
    if result_format == "rows":
        parts.append("SET enable_duckdb_fallback = false;")
    # Open the nsys capture range BEFORE the first (cold) iteration so the cold
    # run is profiled too. LOAD initializes the GPU pools before this range;
    # only query execution (cold + every hot iteration) is captured.
    if precmd == "nsys":
        parts.append("CALL profiler_start();")
    query_sql = query_sql.rstrip().rstrip(";") + ";"
    if result_format == "parquet":
        with duckdb.connect() as parser:
            for i in range(1, iterations + 1):
                directory = _precmd_export_path(qdir, i - 1)
                setup, copy_sql, cleanup = copy_statements(
                    parser, query_sql, directory, parquet_compression
                )
                Path(str(directory) + ".sql").write_text(copy_sql + "\n")
                parts.extend(setup)
                parts.extend(
                    ["SET gpu_execution = true;", "SET enable_duckdb_fallback = false;"]
                )
                parts.append(
                    f"INSERT INTO _timings VALUES ({2*i}, 'iter_start_{i}', current_timestamp);"
                )
                parts.append(copy_sql)
                parts.append(
                    f"INSERT INTO _timings VALUES ({2*i+1}, 'iter_{i}', current_timestamp);"
                )
                parts.extend(cleanup)
    else:
        for i in range(1, iterations + 1):
            parts.append(query_sql)
            parts.append(
                f"INSERT INTO _timings VALUES ({i + 1}, 'iter_{i}', current_timestamp);"
            )

    if precmd == "nsys":
        parts.append("CALL profiler_stop();")
    parts.append("SET gpu_execution = false;")

    if pin != "none":
        parts.append(emit_unpin(qnum))

    parts.append(
        f"""COPY (
    SELECT step, runtime_s FROM (
        SELECT
            seq,
            step,
            extract(epoch FROM (ts - LAG(ts) OVER (ORDER BY seq))) AS runtime_s
        FROM _timings
    )
    WHERE seq > 0 AND step NOT LIKE 'iter_start_%'
    ORDER BY seq
) TO '{timing_path}' (FORMAT CSV, HEADER);"""
    )

    with open(sql_path, "w") as f:
        f.write("\n".join(parts))
        f.write("\n")
    return sql_path


def _run_nsys_s3_child(
    source,
    qnum,
    iterations,
    pin,
    qdir,
    query_sql,
    result_format="rows",
    parquet_compression="snappy",
):
    """Profile S3 in Python so credentials can be bound, never written to SQL files."""
    s3_input = S3Input(source)
    con = open_connection(source, gpu_execution=True, s3_input=s3_input)
    try:
        if pin != "none":
            _execute_multi(con, emit_pin(qnum, source, pin_globs=s3_input.pin_globs()))
        con.execute("SET gpu_execution = true;")
        if result_format == "rows":
            con.execute("SET enable_duckdb_fallback = false")
        s3_input.refresh_secret(con, True)
        runtimes = []
        con.execute("CALL profiler_start();")
        try:
            for iteration in range(iterations):
                timed_sql, cleanup = query_sql, []
                if result_format == "parquet":
                    directory = _precmd_export_path(qdir, iteration)
                    setup, timed_sql, cleanup = copy_statements(
                        con, query_sql, directory, parquet_compression
                    )
                    Path(str(directory) + ".sql").write_text(timed_sql + "\n")
                    for statement in setup:
                        con.execute(statement)
                    con.execute("SET gpu_execution = true")
                    con.execute("SET enable_duckdb_fallback = false")
                try:
                    start = time.perf_counter()
                    con.execute(timed_sql).fetchall()
                    runtimes.append(time.perf_counter() - start)
                finally:
                    for statement in cleanup:
                        con.execute(statement)
        finally:
            con.execute("CALL profiler_stop();")
        with open(os.path.join(qdir, "timings.csv"), "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["step", "runtime_s"])
            writer.writerow(["views", 0])
            for i, runtime in enumerate(runtimes, 1):
                writer.writerow([f"iter_{i}", runtime])
        if pin != "none":
            _execute_multi(con, emit_unpin(qnum))
    finally:
        con.close()


def run_nsys_profile(
    queries,
    source,
    iterations,
    writer,
    *,
    benchmark_dir,
    pin,
    query_texts,
    config_path,
    query_timeout,
    data_source="parquet",
    s3_input=None,
):
    """Profile each query with NVIDIA Nsight Systems: one DuckDB subprocess per query.

    Per query, builds a temp SQL file that registers views, optionally pins
    tables, then runs all N iterations (cold + hot) inside a single
    profiler_start / profiler_stop range so the cold run is profiled too, and
    emits a timings.csv via DuckDB's COPY. The subprocess is wrapped by
    `nsys profile --capture-range=cudaProfilerApi`, producing one
    .nsys-rep + .sqlite per query under <bench>/sirius/q<N>/.

    Iteration runtimes from timings.csv are written into csv/runtimes.csv with
    engine="sirius" and iteration=0..N-1.
    """
    if s3_input is None and not os.path.isfile(DUCKDB_BIN):
        raise SystemExit(
            f"DuckDB binary not found at {DUCKDB_BIN}. "
            "Build sirius-duckdb first (see sirius-duckdb/README.md)."
        )
    if not shutil.which("nsys"):
        raise SystemExit("nsys (NVIDIA Nsight Systems) not found in PATH.")

    log(
        "nsys-profile: one nsys-wrapped DuckDB subprocess per query "
        f"(iterations={iterations}, query_timeout={query_timeout}s)"
    )
    pin_enabled = pin != "none"

    for qnum in queries:
        qdir = _query_dir(benchmark_dir, "sirius", qnum)
        sub_log_dir = os.path.join(qdir, "log_dir")
        os.makedirs(sub_log_dir, exist_ok=True)

        if s3_input is None:
            sql_path = _build_precmd_temp_sql(
                qnum,
                query_texts[query_name(qnum)],
                source,
                iterations,
                pin,
                qdir,
                "nsys",
                data_source,
                getattr(writer, "result_format", "rows"),
                getattr(writer, "parquet_compression", "snappy"),
            )
        nsys_output = os.path.join(qdir, "nsys")
        stdout_path = os.path.join(qdir, "nsys_stdout.txt")

        nsys_cmd = [
            "nsys",
            "profile",
            "--trace=cuda,nvtx",
            "--sample=none",
            "--cudabacktrace=none",
            # profiler_start/stop (in the temp SQL) bracket the cold + hot
            # iterations; capture only that range so the process-startup
            # GPU-pool init stays out of the trace.
            "--capture-range=cudaProfilerApi",
            "--capture-range-end=stop",
        ]
        # For duckdb source, open the .duckdb file as the CLI's default database
        # (its native TPC-H tables become queryable by name) — mirroring
        # open_connection / run_tpch_duckdb.sh. For parquet, the in-script
        # CREATE VIEW read_parquet statements supply the tables, so no DB arg.
        if s3_input is not None:
            duckdb_invocation = [
                sys.executable,
                os.path.abspath(__file__),
                "--_nsys-s3-child",
                source,
                str(qnum),
                str(iterations),
                pin,
                qdir,
                PIN_COMPRESSION_PLAN_DIR or "",
                query_texts[query_name(qnum)],
            ]
        else:
            duckdb_invocation = [DUCKDB_BIN]
            if data_source == "duckdb":
                duckdb_invocation.append(source)
            duckdb_invocation += [
                # -unsigned mirrors the Python runner's allow_unsigned_extensions
                # config (open_connection): without it, the DuckDB CLI rejects
                # locally-built (unsigned) Sirius extensions.
                "-unsigned",
                "-f",
                sql_path,
            ]
        nsys_cmd.extend(
            [
                "--output",
                nsys_output,
                "--force-overwrite=true",
                "--stats=false",
                "--export=sqlite",
                *duckdb_invocation,
            ]
        )

        env = os.environ.copy()
        if config_path:
            env["SIRIUS_CONFIG_FILE"] = config_path
        if pin_enabled:
            env["SIRIUS_PIN_TIER"] = pin
        env["SIRIUS_LOG_DIR"] = sub_log_dir

        log(f"--- {query_name(qnum)} (nsys, iterations={iterations}) ---")
        log(f"  output: {nsys_output}.nsys-rep / .sqlite")
        start = time.perf_counter()
        try:
            with open(stdout_path, "w") as out:
                proc = subprocess.run(
                    nsys_cmd,
                    timeout=query_timeout + 10,
                    stdout=out,
                    stderr=subprocess.STDOUT,
                    env=env,
                )
        except subprocess.TimeoutExpired:
            wall = time.perf_counter() - start
            log(
                f"  {query_name(qnum)} TIMED OUT after {wall:.1f}s "
                f"(timeout={query_timeout + 10}s)"
            )
            for it in range(iterations):
                writer.record("sirius", qnum, it, float("nan"))
            continue
        wall = time.perf_counter() - start
        log(
            f"  {query_name(qnum)} subprocess returned in {wall:.2f}s (exit={proc.returncode})"
        )

        if proc.returncode != 0:
            log(f"  {query_name(qnum)} FAILED — last lines of {stdout_path}:")
            try:
                with open(stdout_path) as f:
                    tail = f.readlines()[-5:]
                for line in tail:
                    log(f"    > {line.rstrip()}")
            except OSError:
                pass
            for it in range(iterations):
                writer.record("sirius", qnum, it, float("nan"))
            continue

        if getattr(writer, "result_format", "rows") == "parquet":
            _inspect_precmd_exports(qdir, iterations, writer.parquet_compression)

        # Parse the DuckDB-emitted timings.csv (rows: views, iter_1, iter_2, ...).
        # The 'views' row is skipped; subsequent rows map to iter=0,1,...
        timing_path = os.path.join(qdir, "timings.csv")
        if not os.path.isfile(timing_path):
            log(f"  {query_name(qnum)} WARNING: no timings.csv produced; recording NaN")
            for it in range(iterations):
                writer.record("sirius", qnum, it, float("nan"))
            continue
        with open(timing_path) as f:
            reader = csv.reader(f)
            next(reader, None)  # header: step,runtime_s
            next(reader, None)  # 'views' row
            it = 0
            for row in reader:
                if len(row) < 2:
                    continue
                try:
                    rt = float(row[1])
                except ValueError:
                    rt = float("nan")
                writer.record("sirius", qnum, it, rt)
                it += 1
            while it < iterations:
                writer.record("sirius", qnum, it, float("nan"))
                it += 1


def run_gdb(
    queries,
    source,
    iterations,
    writer,
    *,
    benchmark_dir,
    pin,
    query_texts,
    config_path,
    query_timeout,
    data_source="parquet",
):
    """Run each query under batch-mode GDB and save an all-thread backtrace.

    GDB starts the DuckDB CLI automatically. Its complete transcript, including
    the all-thread backtrace emitted when the inferior stops, is written to
    ``<benchmark>/sirius/q<N>/gdb_stdout.txt``. Successful runs retain the same
    SQL-generated iteration timings as the Nsight path.
    """
    if not os.path.isfile(DUCKDB_BIN):
        raise SystemExit(
            f"DuckDB binary not found at {DUCKDB_BIN}. "
            "Build sirius-duckdb first (see sirius-duckdb/README.md)."
        )
    if not shutil.which("gdb"):
        raise SystemExit("gdb not found in PATH.")

    log(
        "gdb: one batch-mode GDB DuckDB subprocess per query "
        f"(iterations={iterations}, query_timeout={query_timeout}s)"
    )
    pin_enabled = pin != "none"

    for qnum in queries:
        qdir = _query_dir(benchmark_dir, "sirius", qnum)
        sub_log_dir = os.path.join(qdir, "log_dir")
        os.makedirs(sub_log_dir, exist_ok=True)

        sql_path = _build_precmd_temp_sql(
            qnum,
            query_texts[query_name(qnum)],
            source,
            iterations,
            pin,
            qdir,
            "gdb",
            data_source,
            getattr(writer, "result_format", "rows"),
            getattr(writer, "parquet_compression", "snappy"),
        )
        stdout_path = os.path.join(qdir, "gdb_stdout.txt")

        duckdb_invocation = [DUCKDB_BIN]
        if data_source == "duckdb":
            duckdb_invocation.append(source)
        duckdb_invocation += ["-unsigned", "-f", sql_path]
        gdb_cmd = [
            "gdb",
            "--batch",
            "--return-child-result",
            "-ex",
            "set pagination off",
            "-ex",
            "run",
            "-ex",
            "thread apply all backtrace",
            "--args",
            *duckdb_invocation,
        ]

        env = os.environ.copy()
        if config_path:
            env["SIRIUS_CONFIG_FILE"] = config_path
        if pin_enabled:
            env["SIRIUS_PIN_TIER"] = pin
        env["SIRIUS_LOG_DIR"] = sub_log_dir

        log(f"--- {query_name(qnum)} (gdb, iterations={iterations}) ---")
        log(f"  output: {stdout_path}")
        start = time.perf_counter()
        try:
            with open(stdout_path, "w") as out:
                proc = subprocess.run(
                    gdb_cmd,
                    timeout=query_timeout + 10,
                    stdout=out,
                    stderr=subprocess.STDOUT,
                    env=env,
                )
        except subprocess.TimeoutExpired:
            wall = time.perf_counter() - start
            log(
                f"  {query_name(qnum)} TIMED OUT after {wall:.1f}s "
                f"(timeout={query_timeout + 10}s)"
            )
            for it in range(iterations):
                writer.record("sirius", qnum, it, float("nan"))
            continue
        wall = time.perf_counter() - start
        log(
            f"  {query_name(qnum)} subprocess returned in {wall:.2f}s (exit={proc.returncode})"
        )

        if proc.returncode != 0:
            log(f"  {query_name(qnum)} FAILED — inspect {stdout_path}")
            for it in range(iterations):
                writer.record("sirius", qnum, it, float("nan"))
            continue

        if getattr(writer, "result_format", "rows") == "parquet":
            _inspect_precmd_exports(qdir, iterations, writer.parquet_compression)

        timing_path = os.path.join(qdir, "timings.csv")
        if not os.path.isfile(timing_path):
            log(f"  {query_name(qnum)} WARNING: no timings.csv produced; recording NaN")
            for it in range(iterations):
                writer.record("sirius", qnum, it, float("nan"))
            continue
        with open(timing_path) as f:
            reader = csv.reader(f)
            next(reader, None)  # header: step,runtime_s
            next(reader, None)  # 'views' row
            it = 0
            for row in reader:
                if len(row) < 2:
                    continue
                try:
                    rt = float(row[1])
                except ValueError:
                    rt = float("nan")
                writer.record("sirius", qnum, it, rt)
                it += 1
            while it < iterations:
                writer.record("sirius", qnum, it, float("nan"))
                it += 1


def print_runtime_summary(runtime_csv):
    """Print a per-engine table of query runtimes with one column per iteration and a Total row."""
    data = {}
    iterations_seen = set()
    with open(runtime_csv, newline="") as f:
        for row in csv.DictReader(f):
            eng = row["engine"]
            qname = row["query"]
            if qname == "TOTAL":
                continue
            it = int(row["iteration"])
            try:
                rt = float(row["runtime_s"])
            except (ValueError, KeyError):
                rt = float("nan")
            data.setdefault(eng, {}).setdefault(qname, {})[it] = rt
            iterations_seen.add(it)

    if not data:
        return

    n_iters = max(iterations_seen) + 1 if iterations_seen else 0
    iter_labels = [f"iter{i}" for i in range(n_iters)]
    q_w, col_w = 7, 10

    def _fmt(v):
        return f"{'nan':>{col_w}}" if math.isnan(v) else f"{v:{col_w}.4f}"

    def _qnum(name):
        try:
            return int(name.lstrip("q"))
        except ValueError:
            return 0

    print()
    print("=== Runtime Summary (seconds) ===")
    for eng in sorted(data):
        print(f"\n[{eng}]")
        header = f"{'Query':<{q_w}}" + "".join(
            f"  {lbl:>{col_w}}" for lbl in iter_labels
        )
        sep = "-" * len(header)
        print(header)
        print(sep)

        col_totals = [0.0] * n_iters
        for qname in sorted(data[eng], key=_qnum):
            cells = []
            for i in range(n_iters):
                rt = data[eng][qname].get(i, float("nan"))
                cells.append(_fmt(rt))
                if not math.isnan(rt):
                    col_totals[i] += rt
            print(f"{qname:<{q_w}}" + "".join(f"  {c}" for c in cells))

        print(sep)
        total_cells = [f"{t:{col_w}.4f}" for t in col_totals]
        print(f"{'Total':<{q_w}}" + "".join(f"  {c}" for c in total_cells))
    print()


def split_sirius_log(log_dir, benchmark_dir, queries, iterations, query_texts):
    """Split the combined Sirius spdlog into one log file per query.

    A query's segment runs from its `QueryBegin: SQL: <sql>` marker to the next such
    marker. Benchmarked-query begins are identified by matching the logged
    (whitespace-normalized) SQL against the rendered query text, so interleaved control
    statements (`SET gpu_execution`, `CALL pin_table`/`unpin_table`, `CREATE VIEW`,
    `LOAD`) are ignored and segments are grouped by query content. This is robust
    across data sources (parquet/duckdb), pinning on/off, and every profile --
    it keys on query text, not on statement counts or run ordering.
    """
    log_files = sorted(glob.glob(os.path.join(log_dir, "sirius*.log")))
    if not log_files:
        log("No sirius*.log found; skipping per-query log split")
        return
    log(f"Splitting {len(log_files)} Sirius log file(s) per query")
    lines = []
    for log_path in log_files:
        with open(log_path, errors="replace") as f:
            lines.extend(f.readlines())

    known = {_norm_sql_for_log(query_texts[query_name(q)]): q for q in queries}

    begin_marker = "QueryBegin: "
    sql_marker = " SQL: "
    begins = []  # (qnum, line_index), in log order
    for i, line in enumerate(lines):
        pos = line.find(begin_marker)
        if pos == -1:
            continue
        sql_pos = line.find(sql_marker, pos)
        if sql_pos == -1:
            continue
        qnum = known.get(_norm_sql_for_log(line[sql_pos + len(sql_marker) :]))
        if qnum is not None:
            begins.append((qnum, i))

    if not begins:
        log("No matched query begins in the Sirius log; skipping per-query split")
        return

    expected = len(queries) * iterations
    if len(begins) != expected:
        log(
            f"WARNING: expected {expected} query begins, matched {len(begins)} in "
            f"{log_path} (a query may have errored); writing what matched"
        )

    per_query_spans = {q: [] for q in queries}
    for k, (qnum, start) in enumerate(begins):
        end = begins[k + 1][1] if k + 1 < len(begins) else len(lines)
        per_query_spans[qnum].append((start, end))

    for q, span_list in per_query_spans.items():
        if not span_list:
            continue
        qdir = os.path.join(benchmark_dir, "sirius", query_name(q))
        os.makedirs(qdir, exist_ok=True)
        out_path = os.path.join(qdir, "sirius.log")
        with open(out_path, "w") as out:
            for start, end in span_list:
                out.writelines(lines[start:end])
    log(f"Per-query Sirius logs written under {os.path.join(benchmark_dir, 'sirius')}/")


_ATTR_LINE_RE = re.compile(r"\[io_attribution\]\s+(query_delta|session_total)\s+(.*)")
_QUERY_BEGIN_KEY_RE = re.compile(
    r"QueryBegin:\s+instance=(\S+)\s+connection=(\d+)\s+query=(\d+)\s+SQL:\s+(.*)"
)
_GPU_COMPLETE_KEY_RE = re.compile(
    r"Transparent GPU execution: query completed(?:\s+\(instance=(\S+)\s+connection=(\d+)\s+query=(\d+)\))?"
)
_LOG_ERROR_RE = re.compile(r"^(?:\[[^]]+\]\s+)?\[(?:error|critical)\]", re.I)


def _norm_sql_for_log(sql):
    # QueryBegin collapses whitespace but preserves case, including SQL literals.
    return " ".join(sql.split()).rstrip(";").strip()


def _resolve_effective_provider(explicit_provider, benchmark_dir, config_path):
    if explicit_provider is not None:
        return explicit_provider
    for candidate in (
        os.path.join(benchmark_dir, "resolved_config.yaml"),
        config_path,
    ):
        if candidate and os.path.isfile(candidate):
            try:
                doc = _load_yaml(candidate)
                sm = _dig(doc, ("sirius", "executor", "scan_manager")) or {}
                if sm.get("backend") == "cufile":
                    return None
                prov = (_dig(doc, URING_CONFIG_PATH) or {}).get("provider")
                if prov:
                    return str(prov)
            except Exception:
                pass
    return "native"


def audit_sirius_logs(
    log_dir,
    benchmark_dir,
    expected_runs,
    expected_provider=None,
    queries=None,
    query_texts=None,
    require_backend_bytes=False,
    allow_shortfall=False,
):
    """Verify truthful GPU execution (zero silent CPU fallback) and R12 I/O attribution."""
    log_files = sorted(glob.glob(os.path.join(log_dir, "sirius*.log")))
    if not log_files:
        raise SystemExit(
            f"Sirius GPU/attribution audit failed: no sirius*.log found in {log_dir}"
        )
    gpu_completed = 0
    correlated_gpu_completions = Counter()
    correlated_query_deltas = Counter()
    benchmark_query_keys = {}
    observed_runs = Counter()
    active = {}
    problems = []
    known_sql = (
        {_norm_sql_for_log(query_texts[query_name(q)]): q for q in queries}
        if (queries is not None and query_texts is not None)
        else {}
    )
    cpu_fallbacks = 0
    fallback_seen = False
    query_deltas = []
    session_totals = []
    conservation_errors = []
    role_mismatches = []
    io_error_records = []
    io_canceled_records = []
    expected_role = (
        f"scan_{expected_provider}" if expected_provider is not None else None
    )

    for log_path in log_files:
        with open(log_path, errors="replace") as f:
            for line in f:
                if _LOG_ERROR_RE.match(line):
                    problems.append(f"error in {os.path.basename(log_path)}")
                bm = _QUERY_BEGIN_KEY_RE.search(line)
                if bm:
                    fallback_seen = False
                    qnum = known_sql.get(_norm_sql_for_log(bm.group(4)))
                    key = (bm.group(1), int(bm.group(2)), int(bm.group(3)))
                    if key in benchmark_query_keys:
                        problems.append(f"duplicate benchmark QueryBegin for {key}")
                    active[key[:2]] = key
                    if qnum is not None:
                        benchmark_query_keys[key] = (
                            query_name(qnum),
                            observed_runs[qnum],
                        )
                        observed_runs[qnum] += 1
                    # A SQL literal may itself contain an event's text.
                    continue
                if (
                    expected_role
                    and "backend uring did not build its prefetching cache" in line
                ):
                    problems.append("requested uring cache was unavailable")
                gm = _GPU_COMPLETE_KEY_RE.search(line)
                if gm:
                    if gm.group(1) is not None:
                        key = (gm.group(1), int(gm.group(2)), int(gm.group(3)))
                        if known_sql and key not in benchmark_query_keys:
                            continue
                        if known_sql and active.get(key[:2]) != key:
                            problems.append(f"GPU completion outside query {key}")
                        correlated_gpu_completions[key] += 1
                    elif known_sql:
                        problems.append("unkeyed GPU completion")
                    gpu_completed += 1
                if (
                    "falling back to DuckDB CPU" in line
                    or "CPU fallback query completed" in line
                    or "Transparent execution fallback" in line
                ):
                    # The serial runner logs both the warning and completion
                    # for a single replay. Either alone still fails the gate.
                    if not fallback_seen:
                        cpu_fallbacks += 1
                        fallback_seen = True
                m = _ATTR_LINE_RE.search(line)
                if not m:
                    continue
                kind = m.group(1)
                kv = {}
                for tok in m.group(2).split():
                    if "=" in tok:
                        k, v = tok.split("=", 1)
                        if k in kv:
                            problems.append(f"duplicate {kind} field {k}")
                        kv[k] = v if k in ("role", "instance") else int(v)
                if kind == "query_delta":
                    key = (kv.get("instance"), kv.get("connection"), kv.get("query"))
                    if known_sql and key not in benchmark_query_keys:
                        # Control statements and setup reads cannot supply benchmark bytes.
                        continue
                    if known_sql and active.get(key[:2]) != key:
                        problems.append(f"query_delta outside query {key}")
                    correlated_query_deltas[key] += 1
                    query_deltas.append(kv)
                else:
                    session_totals.append(kv)
                # A truncated line must not turn missing error counters into zeros.
                required = {
                    "scan_backend_bytes",
                    "demand_host_bytes",
                    "prefetch_bytes",
                    "demand_device_bytes",
                    "dual_target_bytes",
                    "cache_hit_bytes",
                    "error_count",
                    "canceled_count",
                    "disk_spill_read_bytes",
                    "disk_spill_write_bytes",
                    "disk_spill_error_count",
                    "disk_spill_canceled_count",
                }
                if missing := required.difference(kv):
                    problems.append(f"incomplete {kind}: missing {sorted(missing)}")
                if any(kv.get(k, 0) < 0 for k in required):
                    problems.append(f"negative counter in {kind}")
                lhs = kv.get("scan_backend_bytes", -1)
                rhs = (
                    kv.get("demand_host_bytes", 0)
                    + kv.get("prefetch_bytes", 0)
                    + kv.get("demand_device_bytes", 0)
                    + kv.get("dual_target_bytes", 0)
                )
                if lhs != rhs:
                    conservation_errors.append((kind, lhs, rhs))
                if expected_role and kv.get("role") != expected_role:
                    role_mismatches.append((kind, kv.get("role"), expected_role))
                for prefix in ("", "disk_spill_"):
                    if errors := kv.get(prefix + "error_count", 0):
                        io_error_records.append((prefix + kind, errors))
                    if canceled := kv.get(prefix + "canceled_count", 0):
                        io_canceled_records.append((prefix + kind, canceled))
    matched_benchmark_gpu = sum(
        correlated_gpu_completions[key] == 1 for key in benchmark_query_keys
    )
    matched_benchmark_deltas = sum(
        correlated_query_deltas[key] == 1 for key in benchmark_query_keys
    )

    summary = {
        "expected_runs": expected_runs,
        "gpu_completed": gpu_completed,
        "benchmark_query_begins": len(benchmark_query_keys),
        "benchmark_runs": [
            dict(
                query=q,
                iteration=it,
                instance=k[0],
                connection=k[1],
                ordinal=k[2],
                completions=correlated_gpu_completions[k],
                deltas=correlated_query_deltas[k],
            )
            for k, (q, it) in benchmark_query_keys.items()
        ],
        "matched_benchmark_gpu_completions": matched_benchmark_gpu,
        "matched_benchmark_query_deltas": matched_benchmark_deltas,
        "cpu_fallbacks": cpu_fallbacks,
        "expected_provider": expected_provider,
        "query_delta_count": len(query_deltas),
        "sum_query_delta_backend_bytes": sum(
            d.get("scan_backend_bytes", 0) for d in query_deltas
        ),
        "sum_query_delta_demand_host_bytes": sum(
            d.get("demand_host_bytes", 0) for d in query_deltas
        ),
        "sum_query_delta_prefetch_bytes": sum(
            d.get("prefetch_bytes", 0) for d in query_deltas
        ),
        "sum_query_delta_demand_device_bytes": sum(
            d.get("demand_device_bytes", 0) for d in query_deltas
        ),
        "sum_query_delta_dual_target_bytes": sum(
            d.get("dual_target_bytes", 0) for d in query_deltas
        ),
        "sum_query_delta_cache_hit_bytes": sum(
            d.get("cache_hit_bytes", 0) for d in query_deltas
        ),
        "sum_query_delta_host_read_io_calls": sum(
            d.get("host_read_io_calls", 0) for d in query_deltas
        ),
        "sum_query_delta_dual_target_merged_slices": sum(
            d.get("dual_target_merged_slices", 0) for d in query_deltas
        ),
        "sum_query_delta_dual_target_strict_subrange_slices": sum(
            d.get("dual_target_strict_subrange_slices", 0) for d in query_deltas
        ),
        "session_totals": session_totals,
        "conservation_errors": conservation_errors,
        "role_mismatches": role_mismatches,
        "io_error_records": io_error_records,
        "io_canceled_records": io_canceled_records,
    }
    audit_path = os.path.join(benchmark_dir, "io_attribution_audit.json")
    with open(audit_path, "w") as out:
        json.dump(summary, out, indent=2)
    log(
        f"Sirius audit: gpu_completed={gpu_completed}/{expected_runs} "
        f"correlated={matched_benchmark_gpu}/{len(benchmark_query_keys)} "
        f"cpu_fallbacks={cpu_fallbacks} "
        f"backend_bytes={summary['sum_query_delta_backend_bytes']} "
        f"(host={summary['sum_query_delta_demand_host_bytes']}, "
        f"prefetch={summary['sum_query_delta_prefetch_bytes']}, "
        f"device={summary['sum_query_delta_demand_device_bytes']}, "
        f"dual={summary['sum_query_delta_dual_target_bytes']}) "
        f"cache_hit_bytes={summary['sum_query_delta_cache_hit_bytes']} -> {audit_path}"
    )
    if cpu_fallbacks > 0:
        problems.append(f"detected {cpu_fallbacks} silent CPU fallback(s) in GPU run")
    if not allow_shortfall:
        if known_sql:
            iterations, remainder = divmod(expected_runs, len(queries))
            expected = Counter({q: iterations for q in queries})
            if remainder or observed_runs != expected:
                problems.append(
                    f"benchmark QueryBegin counts differ: expected {dict(expected)}, saw {dict(observed_runs)}"
                )
            if matched_benchmark_gpu != expected_runs:
                problems.append(
                    f"expected one GPU completion per run, matched {matched_benchmark_gpu}/{expected_runs}"
                )
            if matched_benchmark_deltas != expected_runs:
                problems.append(
                    f"expected one query_delta per run, matched {matched_benchmark_deltas}/{expected_runs}"
                )
        else:
            if gpu_completed < expected_runs:
                problems.append(
                    f"expected at least {expected_runs} GPU query completions, saw {gpu_completed}"
                )
            if len(query_deltas) < expected_runs:
                problems.append(
                    f"expected at least {expected_runs} [io_attribution] query_delta records, saw {len(query_deltas)}"
                )
    if len(session_totals) < 1:
        problems.append("missing [io_attribution] session_total record in Sirius log")
    else:
        sum_session_bytes = sum(
            st.get("scan_backend_bytes", 0) for st in session_totals
        )
        if sum_session_bytes < summary["sum_query_delta_backend_bytes"]:
            problems.append(
                f"session_total scan_backend_bytes ({sum_session_bytes}) < "
                f"sum(query_delta) ({summary['sum_query_delta_backend_bytes']})"
            )
    if conservation_errors:
        problems.append(f"I/O attribution conservation errors: {conservation_errors}")
    if role_mismatches:
        problems.append(f"I/O attribution role mismatches: {role_mismatches}")
    if io_error_records:
        problems.append(f"non-zero I/O attribution error_count: {io_error_records}")
    if io_canceled_records:
        problems.append(
            f"non-zero I/O attribution canceled_count: {io_canceled_records}"
        )
    if (
        not allow_shortfall
        and require_backend_bytes
        and summary["sum_query_delta_backend_bytes"] <= 0
    ):
        problems.append(
            "expected positive scan_backend_bytes on unpinned cold local benchmark run"
        )
    if problems:
        raise SystemExit(
            "Sirius GPU/attribution audit failed:\n  - " + "\n  - ".join(problems)
        )
    return summary


def verify_runtime_completeness(runtime_csv, engines, queries, iterations):
    """Verify runtimes.csv contains finite non-negative timings for every (engine, query, iteration)."""
    expected = {
        (engine, query_name(q), it)
        for engine in engines
        for q in queries
        for it in range(iterations)
    }
    seen = {}
    problems = []
    with open(runtime_csv, newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if row["query"] == "TOTAL":
                continue
            key = (row["engine"], row["query"], int(row["iteration"]))
            if key in seen:
                problems.append(f"duplicate runtime row for {key}")
                continue
            val = float(row["runtime_s"])
            if not math.isfinite(val) or val < 0.0:
                problems.append(
                    f"non-finite or negative runtime for {key}: {row['runtime_s']}"
                )
            seen[key] = val
    missing = sorted(expected - set(seen))
    if missing:
        problems.append(f"missing {len(missing)} runtime row(s): {missing[:5]}")
    extra = sorted(set(seen) - expected)
    if extra:
        problems.append(f"unexpected runtime row(s): {extra[:5]}")
    if problems:
        raise SystemExit(
            "Runtime completeness check failed:\n  - " + "\n  - ".join(problems)
        )


_TPCH_ORDER_KEYS = {
    "q1": ((0, False), (1, False)),
    "q2": ((0, True), (2, False), (1, False), (3, False)),
    "q3": ((1, True), (2, False)),
    "q4": ((0, False),),
    "q5": ((1, True),),
    "q7": ((0, False), (1, False), (2, False)),
    "q8": ((0, False),),
    "q9": ((0, False), (1, True)),
    "q10": ((2, True),),
    "q11": ((1, True),),
    "q12": ((0, False),),
    "q13": ((1, True), (0, True)),
    "q15": ((0, False),),
    "q16": ((3, True), (0, False), (1, False), (2, False)),
    "q18": ((4, True), (3, False)),
    "q20": ((0, False),),
    "q21": ((1, True), (0, False)),
    "q22": ((0, False),),
}


def _order_key_values_equal(a, b, abs_tol):
    if isinstance(a, float) and isinstance(b, float):
        return math.isclose(a, b, rel_tol=0.0, abs_tol=abs_tol)
    return a == b


def _order_keys_equal(row_a, row_b, order_keys, abs_tol):
    return all(
        _order_key_values_equal(row_a[col], row_b[col], abs_tol)
        for col, _ in order_keys
    )


def _canonical_sort_value(v):
    if v is None:
        return (0, 0)
    if isinstance(v, bool):
        return (1, int(v))
    if isinstance(v, (int, Decimal)):
        return (2, Decimal(v).normalize())
    if isinstance(v, float):
        return (2, Decimal(str(round(v, 9))))
    return (3, type(v).__name__, str(v))


def _canonical_row_key(row):
    return tuple(_canonical_sort_value(v) for v in row)


def _match_tie_group(duck_group, sir_group, base_index, abs_tol):
    duck_sorted = sorted(duck_group, key=_canonical_row_key)
    sir_sorted = sorted(sir_group, key=_canonical_row_key)
    if all(_rows_match(d, s, abs_tol) for d, s in zip(duck_sorted, sir_sorted)):
        return None
    # Float values within abs_tol across a rounding boundary can sort into adjacent slots;
    # fall back to exact tolerance-aware matching inside the tie group.
    used = [False] * len(sir_sorted)
    for offset, d in enumerate(duck_sorted):
        found = False
        for k, s in enumerate(sir_sorted):
            if not used[k] and _rows_match(d, s, abs_tol):
                used[k] = True
                found = True
                break
        if not found:
            return (base_index + offset, d, sir_sorted[offset])
    return None


def _is_order_key_monotonic(prev_row, cur_row, order_keys, abs_tol, nulls_last_by_col):
    for col, desc in order_keys:
        a, b = prev_row[col], cur_row[col]
        if _order_key_values_equal(a, b, abs_tol):
            continue
        if a is None or b is None:
            nulls_last = nulls_last_by_col.get(col)
            if nulls_last is None:
                nulls_last = b is None
                nulls_last_by_col[col] = nulls_last
            return (b is None) if nulls_last else (a is None)
        return (a > b) if desc else (a < b)
    return True


def _limit_tie_matches(sql, fetch_boundary, order_keys, start, duck_rows, sir_rows):
    """Only a LIMIT cutting an equal-key group permits different rows at the end."""
    limit = re.search(r"\blimit\s+(\d+)\s*;?\s*$", sql, re.I)
    if not fetch_boundary or not limit or int(limit[1]) != len(duck_rows):
        return False
    boundary = duck_rows[start]
    columns = ", ".join(f"c{i}" for i in range(len(boundary)))
    predicate = " AND ".join(f"c{i} IS NOT DISTINCT FROM ?" for i, _ in order_keys)
    # The SQL comes from the current TPC-H renderer, never the reference directory.
    query = f"SELECT * FROM ({sql[:limit.start()]}) AS t({columns}) WHERE {predicate}"
    complete = Counter(fetch_boundary(query, [boundary[i] for i, _ in order_keys]))
    return all(Counter(rows[start:]) <= complete for rows in (duck_rows, sir_rows))


def _validate_ordered_rows(
    duck_rows, sir_rows, order_keys, abs_tol, sql="", fetch_boundary=None
):
    """Validate ORDER BY rows: enforce monotonic sort keys while allowing permutations within equal-key tie groups."""
    nulls_last_by_col = {}
    for rows in (duck_rows, sir_rows):
        for i in range(1, len(rows)):
            if not _is_order_key_monotonic(
                rows[i - 1], rows[i], order_keys, abs_tol, nulls_last_by_col
            ):
                return (i, duck_rows[i], sir_rows[i])
    n = len(duck_rows)
    i = 0
    while i < n:
        j = i + 1
        while j < n and _order_keys_equal(
            duck_rows[i], duck_rows[j], order_keys, abs_tol
        ):
            j += 1
        if j - i == 1:
            mismatch = (
                None
                if _rows_match(duck_rows[i], sir_rows[i], abs_tol)
                else (i, duck_rows[i], sir_rows[i])
            )
        else:
            mismatch = _match_tie_group(duck_rows[i:j], sir_rows[i:j], i, abs_tol)
        if mismatch is not None:
            if (
                j != n
                or not all(
                    _order_keys_equal(duck_rows[i], s, order_keys, abs_tol)
                    for s in sir_rows[i:j]
                )
                or not _limit_tie_matches(
                    sql, fetch_boundary, order_keys, i, duck_rows, sir_rows
                )
            ):
                return mismatch
        i = j
    return None


def _has_top_level_order_by(sql):
    """Return True if SQL has a top-level ORDER BY clause outside parentheses, strings, and comments."""
    if not sql:
        return False
    depth = 0
    in_single = False
    in_double = False
    in_line_comment = False
    in_block_comment = False
    top_chars = []
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if in_line_comment:
            if ch == "\n":
                in_line_comment = False
            top_chars.append(" ")
            i += 1
        elif in_block_comment:
            if ch == "*" and nxt == "/":
                in_block_comment = False
                top_chars.append("  ")
                i += 2
            else:
                top_chars.append(" ")
                i += 1
        elif in_single:
            if ch == "'" and nxt == "'":
                top_chars.append("  ")
                i += 2
            elif ch == "'":
                in_single = False
                top_chars.append(" ")
                i += 1
            else:
                top_chars.append(" ")
                i += 1
        elif in_double:
            if ch == '"' and nxt == '"':
                top_chars.append("  ")
                i += 2
            elif ch == '"':
                in_double = False
                top_chars.append(" ")
                i += 1
            else:
                top_chars.append(" ")
                i += 1
        elif ch == "-" and nxt == "-":
            in_line_comment = True
            top_chars.append("  ")
            i += 2
        elif ch == "/" and nxt == "*":
            in_block_comment = True
            top_chars.append("  ")
            i += 2
        elif ch == "'":
            in_single = True
            top_chars.append(" ")
            i += 1
        elif ch == '"':
            in_double = True
            top_chars.append(" ")
            i += 1
        elif ch == "(":
            depth += 1
            top_chars.append(" ")
            i += 1
        elif ch == ")":
            depth = max(0, depth - 1)
            top_chars.append(" ")
            i += 1
        elif depth == 0:
            top_chars.append(ch)
            i += 1
        else:
            top_chars.append(" ")
            i += 1
    return bool(re.search(r"\border\s+by\b", "".join(top_chars), re.IGNORECASE))


def _compare_result_pair(
    duck_path, sir_path, qname, workload, query_texts, fetch_boundary=None
):
    sql = (query_texts or {}).get(qname, "")
    # Only TPC-H has a known ordering contract. Other workloads can have ties
    # on a subset of the output columns and retain multiset comparison.
    order_keys = _TPCH_ORDER_KEYS.get(qname) if workload is None else None
    if order_keys and query_texts is not None and not _has_top_level_order_by(sql):
        order_keys = None
    if not order_keys:
        with open(duck_path, "rb") as fd, open(sir_path, "rb") as fs:
            if fd.read() == fs.read():
                return ("success", None, "byte-exact match")
    try:
        duck_rows = _load_result_file(duck_path)
        sir_rows = _load_result_file(sir_path)
    except Exception as e:
        return ("error", f"parse error - {e}", None)
    if len(duck_rows) != len(sir_rows):
        return (
            "validation",
            f"row count mismatch - duckdb={len(duck_rows)} sirius={len(sir_rows)}",
            None,
        )
    if order_keys and duck_rows and query_texts is None:
        if any(col >= len(duck_rows[0]) for col, _ in order_keys):
            order_keys = None
    if order_keys is not None:
        try:
            mismatch = _validate_ordered_rows(
                duck_rows, sir_rows, order_keys, VALIDATION_ABS_TOL, sql, fetch_boundary
            )
        except Exception as exc:
            return ("error", f"ORDER BY validation failed: {exc}", None)
    else:
        duck_cmp = sorted(duck_rows, key=_canonical_row_key)
        sir_cmp = sorted(sir_rows, key=_canonical_row_key)
        mismatch = None
        for i, (d, s) in enumerate(zip(duck_cmp, sir_cmp)):
            if not _rows_match(d, s, VALIDATION_ABS_TOL):
                mismatch = (i, d, s)
                break
    if mismatch is None:
        mode_note = "order-preserving" if order_keys else "unordered"
        return (
            "success",
            None,
            f"within tolerance ({mode_note}, abs_tol={VALIDATION_ABS_TOL}, {len(duck_rows)} rows)",
        )
    i, d, s = mismatch
    order_note = " (ORDER BY order check)" if order_keys else ""
    return (
        "validation",
        f"row {i} mismatch{order_note}: duckdb={d} sirius={s}",
        None,
    )


def validate(
    sirius_dir,
    duckdb_dir,
    queries,
    workload=None,
    query_texts=None,
    iterations=None,
    fetch_boundary=None,
    iteration_results=None,
):
    """Compare saved Sirius vs DuckDB result.txt files under two independent directories.

    Each is a directory of q<N>/result.txt (and optional q<N>/iter_<i>/result.txt)
    files — sirius_dir and duckdb_dir need not share a parent, so a DuckDB reference
    captured anywhere (e.g. via --duckdb-results) can be validated in place, with
    nothing copied.

    Ordered TPC-H results must be monotonic even when byte-identical. Only
    differing rows tied at a LIMIT boundary need an untimed CPU lookup.
    VALIDATION_ABS_TOL applies to Python floats only.

    Returns dict[qnum, {"status": "success"|"validation"|"error", "detail": str|None}].
    "error" covers missing/unparsable result files (structural failure, no
    comparison was possible); "validation" covers a comparison that ran but
    didn't match (row count or value mismatch); "success" is a match.
    """
    log(f"Validating {sirius_dir} against {duckdb_dir}")
    results = {}
    for qnum in queries:
        qname = query_name(qnum)
        if workload is not None and qnum == "pagerank":
            # The unordered edge sample can differ between engines. Do not
            # compare IDs/checksums from different samples as exact references.
            try:
                for directory in (sirius_dir, duckdb_dir):
                    files = sorted(
                        (Path(directory) / qname).glob("metadata_iter*.json")
                    )
                    if len(files) != workload.iterations:
                        raise ValueError("Missing per-iteration PageRank checks")
                    for path in files:
                        if not json.loads(path.read_text())["invariants"]["passed"]:
                            raise ValueError(f"PageRank invariants failed: {path}")
                results[qnum] = {
                    "status": "success",
                    "detail": "rank invariants only; unordered samples may differ",
                }
            except (OSError, ValueError, KeyError) as exc:
                results[qnum] = {"status": "validation", "detail": str(exc)}
            continue
        # Under --keep-going a later iteration can fail after an earlier one wrote
        # result.txt, so that result says nothing about the failed run.
        failed_in = [
            engine
            for engine, directory in (("duckdb", duckdb_dir), ("sirius", sirius_dir))
            if os.path.exists(os.path.join(directory, qname, "error.txt"))
        ]
        if failed_in:
            detail = f"run failed on {', '.join(failed_in)} (see error.txt)"
            print(f"❌ {qname}: {detail}")
            results[qnum] = {"status": "error", "detail": detail}
            continue
        duck_path = os.path.join(duckdb_dir, qname, "result.txt")
        sir_qdir = os.path.join(sirius_dir, qname)
        iter_paths = sorted(glob.glob(os.path.join(sir_qdir, "iter_*", "result.txt")))
        if not os.path.exists(duck_path):
            print(f"❌ {qname}: missing result.txt (duckdb or sirius)")
            results[qnum] = {
                "status": "error",
                "detail": "missing result.txt (duckdb or sirius)",
            }
            continue
        sir_path = os.path.join(sir_qdir, "result.txt")
        if iterations is not None:
            expected = [
                os.path.join(sir_qdir, f"iter_{it}", "result.txt")
                for it in range(iterations)
            ]
            if set(iter_paths) != set(expected):
                detail = f"expected result.txt in iter_0 through iter_{iterations - 1}, found {[Path(p).parent.name for p in iter_paths]}"
                print(f"❌ {qname}: {detail}")
                results[qnum] = {"status": "error", "detail": detail}
                continue
            iter_paths = expected
        targets = list(iter_paths)
        if os.path.exists(sir_path):
            targets.append(sir_path)
        if not targets:
            results[qnum] = {"status": "error", "detail": "missing result.txt (sirius)"}
            continue

        final_status = "success"
        final_detail = None
        last_note = None
        for it, sp in enumerate(targets):
            # The compatibility copy normally duplicates the final iteration.
            if sp == sir_path and iter_paths and iterations is not None:
                if filecmp.cmp(sp, iter_paths[-1], shallow=False):
                    continue
            status, detail, note = _compare_result_pair(
                duck_path, sp, qname, workload, query_texts, fetch_boundary
            )
            if iteration_results is not None and it < len(iter_paths):
                iteration_results[qnum, it] = status
            if status != "success" and final_status == "success":
                parent_name = os.path.basename(os.path.dirname(sp))
                iter_tag = (
                    f"[{parent_name}] " if parent_name.startswith("iter_") else ""
                )
                final_status = status
                final_detail = f"{iter_tag}{detail}"
            last_note = note
        if final_status == "success":
            suffix = f" ({len(iter_paths)} iterations)" if len(iter_paths) > 1 else ""
            print(f"✓ {qname}: {last_note}{suffix}")
            results[qnum] = {"status": "success", "detail": None}
        else:
            print(f"❌ {qname}: {final_detail}")
            results[qnum] = {"status": final_status, "detail": final_detail}

    passed = sum(1 for v in results.values() if v["status"] == "success")
    failed = [query_name(q) for q, v in results.items() if v["status"] != "success"]
    print(f"\n{'=' * 60}")
    print(f"Validation Summary: {passed}/{len(results)} queries passed")
    if failed:
        print(f"Failed: {', '.join(failed)}")
    print(f"{'=' * 60}")
    return results


def parse_args():
    p = argparse.ArgumentParser(
        description="Run TPC-H, TPC-DS or scale_bench performance tests"
    )
    p.add_argument(
        "--benchmark",
        choices=("tpch", "tpcds", "scale_bench"),
        default="tpch",
        help="Benchmark query/table family (default: tpch)",
    )
    p.add_argument(
        "--temp-dir",
        help="scale_bench scratch parent; only a unique owned child is removed (default: beneath the run directory)",
    )
    p.add_argument(
        "--concurrency",
        type=int,
        default=1,
        help="Concurrent read-only clients sharing one runtime (default: 1); independent of Sirius admission",
    )
    p.add_argument(
        "--concurrency-mode",
        choices=("identical", "cooperative"),
        default="identical",
        help="identical: each client repeats the selected queries (default); cooperative: clients share one query queue, executing each query once per iteration",
    )
    p.add_argument(
        "--stream-order",
        choices=("same", "permuted"),
        default=None,
        help="Concurrent stream order: selected query order or deterministic TPC-H permutations (default: permuted in identical mode); cooperative mode uses selected query order and rejects permuted",
    )
    p.add_argument(
        "--run-timeout",
        type=float,
        default=3600,
        help="Whole concurrent benchmark watchdog in seconds, including setup/cleanup (default: 3600; 0 disables)",
    )
    p.add_argument(
        "--validation-memory-limit-mb",
        type=int,
        default=1024,
        help="Concurrent validation capture budget across all streams/engines in MiB (default: 1024)",
    )
    p.add_argument(
        "--result-format",
        choices=("rows", "fingerprint", "parquet"),
        default=None,
        help="Result format (tpch default: rows; scale_bench default: fingerprint). Parquet exports full results per iteration",
    )
    p.add_argument(
        "--parquet-compression",
        default=os.environ.get("TPCH_PARQUET_COMPRESSION", "snappy"),
        help="Explicit common export codec for both engines",
    )
    p.add_argument(
        "--input",
        type=str,
        required=True,
        help="Input: a parquet directory (--data-source parquet; one .parquet "
        "file or subdir per table), an s3://bucket/prefix parquet directory, "
        "or a single .duckdb file (--data-source duckdb)",
    )
    p.add_argument(
        "--catalog-setup",
        type=str,
        default=None,
        help=(
            "--data-source iceberg: SQL file run on every connection to attach the "
            "catalog (CREATE SECRET ...; ATTACH ...). It holds credentials: keep it "
            "outside the repository. It runs before Sirius is loaded, so it cannot "
            "create SIRIUS_S3 secrets."
        ),
    )
    p.add_argument(
        "--scale-factor",
        type=str,
        default=None,
        help=(
            "TPC-H scale factor used to render scale-dependent query parameters, "
            "notably Q11's FRACTION. Defaults to 1 with a warning for backward "
            "compatibility."
        ),
    )
    p.add_argument(
        "--data-source",
        choices=DATA_SOURCE_CHOICES,
        default="parquet",
        help=(
            "Input data source/format: 'parquet' (a directory of TPC-H parquet "
            "files scanned via read_parquet -> GPU_PARQUET_SCAN) or 'duckdb' (a "
            "single .duckdb file whose native TPC-H tables are scanned via the "
            "GPU-native seq_scan). Pinning works for both. 'iceberg' reads the TPC-H "
            "tables of an attached Iceberg REST catalog: --input is its catalog.schema "
            "and --catalog-setup attaches it; serial runs without pinning only. "
            "NOTE: this is a "
            "flag, distinct from the legacy benchmark_and_validate.sh --data-source "
            "(which also has a redundant 'duckdb-native' alias). (default: parquet)"
        ),
    )
    p.add_argument(
        "--profile",
        choices=PROFILE_CHOICES,
        default=None,
        help=(
            "Cache state to measure. Each value fixes the Sirius cache mode, the "
            "eviction policy, the iteration ordering and what is flushed between "
            "runs, and OVERRIDES cache.mode/cache.eviction in --config. "
            "OMIT IT and the config is used exactly as given, with iterations "
            "back-to-back per query and nothing flushed between runs. "
            "cold (per-query eviction hint and GPU Sirius cache reset, round-robin), "
            "lukewarm (startup eviction hint, LRU retention, round-robin), "
            "hot (startup eviction hint, iterations back-to-back per query). "
            "Local dataset-file eviction uses posix_fadvise(DONTNEED), requires "
            "no sudo, and may be ignored by the filesystem; S3 is skipped. "
            "(default: unset — change nothing)"
        ),
    )
    p.add_argument(
        "--mode",
        choices=MODE_CHOICES,
        default=None,
        help=(
            "Runner mode fixing BOTH the query-execution order and where the "
            "cache is dropped. Unlike --profile, --mode always requests local "
            "dataset-file eviction (and resets the Sirius cache on GPU); it chooses "
            "where. isolated: drop before every query run (grouped order, "
            "'drop q1 drop q2 ...'). sequential: round-robin, drop once at the "
            "start of each iteration ('drop q1 q2 ... q22  drop q1 q2 ...'). "
            "grouped: iterations back-to-back per query, drop once before each "
            "query group ('drop q1 q1 ...  drop q2 q2 ...'). Local dataset-file "
            "eviction uses posix_fadvise(DONTNEED), requires no sudo, and may be "
            "ignored by the filesystem; S3 is skipped. Overrides the ordering "
            "and drop placement implied by --profile. (default: unset)"
        ),
    )
    p.add_argument(
        "--precmd",
        choices=PRECMD_CHOICES,
        default="none",
        help=(
            "Execution wrapper: 'none' uses the normal in-process harness; "
            "'nsys' runs one Nsight Systems-wrapped DuckDB CLI per query; "
            "'gdb' runs one batch-mode GDB DuckDB CLI per query and saves an "
            "all-thread backtrace. Non-none pre-commands require --engine gpu and "
            "do not accept --profile, --validation, or --duckdb-profiling. "
            "(default: none)"
        ),
    )
    p.add_argument(
        "--nsys-profile",
        action="store_true",
        help=argparse.SUPPRESS,
    )
    p.add_argument(
        "--iterations",
        type=int,
        default=1,
        help="Number of iterations per query (default: 1)",
    )
    p.add_argument(
        "--output",
        type=str,
        default=None,
        help=(
            "Root output directory. A timestamped benchmark subdirectory is "
            "created inside it containing config.yml, metadata.json, "
            "csv/runtimes.csv, log_dir/, <engine>/q<N>/result.txt, and "
            "sirius/q<N>/sirius.log "
            f"(default: {DEFAULT_OUTPUT_ROOT})"
        ),
    )
    p.add_argument(
        "--engine",
        choices=ENGINE_CHOICES,
        default="both",
        help="Which engine to benchmark (default: both)",
    )
    p.add_argument(
        "--validation",
        action="store_true",
        help=(
            "After timing, compare GPU and CPU results. Row output compares result.txt "
            f"exactly first, then abs_tol={VALIDATION_ABS_TOL} on float columns. "
            "Parquet output requires matching schemas and exact row multisets. "
            "Requires --engine both."
        ),
    )
    p.add_argument(
        "--queries",
        type=str,
        default=None,
        help="Comma-separated queries: TPC-H/TPC-DS '1,3,6-10', scale_bench 'gb2,workflow' or 'all' (default: all in selected family)",
    )
    p.add_argument(
        "--keep-going",
        action="store_true",
        help=(
            "In-process runners: record a failing query as NaN (error in "
            "<engine>/q<N>/error.txt), skip its remaining iterations, and continue "
            "with the next query instead of aborting the run"
        ),
    )
    p.add_argument(
        "--config",
        type=str,
        default=os.environ.get("SIRIUS_CONFIG_FILE", ""),
        help="Path to Sirius config YAML (default: $SIRIUS_CONFIG_FILE)",
    )
    p.add_argument(
        "--uring-provider",
        choices=("native", "kvikio"),
        default=None,
        help="Override sirius.executor.scan_manager.uring.provider in the effective YAML",
    )
    p.add_argument(
        "--pin",
        choices=PIN_CHOICES,
        default="none",
        help=(
            "Pin TPC-H tables into the Sirius cache (Sirius-only). 'gpu' or "
            "'host' selects the cache tier; 'none' disables pinning. Pin is "
            "per-query under the hot profile and a single union-pin at "
            "session start under cold/lukewarm. 'parquet' pins the undecoded "
            "column-chunk bytes into the pinned file cache instead of "
            "materialising on the GPU, so it needs cache.mode='cucs' and "
            "--data-source parquet. (default: none)"
        ),
    )
    p.add_argument(
        "--pin-after-iteration",
        type=int,
        default=0,
        help=(
            "Number of leading iterations per query (grouped/isolated) or "
            "round-robin pass (sequential) to run unpinned before pinning "
            "kicks in for the remainder, e.g. cold+warm unpinned then hot "
            "pinned. Sirius-only; ignored with --pin none. (default: 0, pin "
            "immediately)"
        ),
    )
    p.add_argument(
        "--compression-plan-dir",
        type=str,
        default=None,
        help=(
            "Directory of per-table Simpatico plan files (<table>.<ext>) for "
            "compressed pins; needs --pin gpu|host. Without it, pins compressed "
            "under the engine's pin_table_compression setting (on by default) "
            "select plans automatically"
        ),
    )
    p.add_argument(
        "--name",
        type=str,
        default=None,
        help=(
            "Label appended to the benchmark output subdirectory under "
            "--output: 'tpch_<ts>_<profile-or-precmd>_<engine>_iter<N>_<NAME>'. The "
            "run's parameters stay in the name, so two labelled runs remain "
            "distinguishable; the timestamp keeps them from colliding."
        ),
    )
    p.add_argument(
        "--duckdb-profiling",
        action="store_true",
        help=(
            "For CPU/DuckDB runs, enable DuckDB's JSON profiler (detailed mode) "
            "and write a per-operator profile to "
            "<benchmark_dir>/duckdb/q<N>/profile_iter<it>.json. Has no effect on "
            "GPU/Sirius runs (Sirius per-operator timing comes from its own logs). "
            "Profiling adds overhead, so profiled CPU runtime_s values are slightly "
            "inflated vs an unprofiled baseline."
        ),
    )
    p.add_argument(
        "--query-timeout",
        type=int,
        default=90,
        help=(
            "Per-query subprocess timeout in seconds for `--precmd nsys|gdb` "
            "(default: 90). Also applies to concurrent requests, including admission wait; "
            "0 disables the concurrent request timeout. Ignored by the serial in-process runner."
        ),
    )
    p.add_argument(
        "--duckdb-results",
        type=str,
        default=None,
        help=(
            "Reuse previously captured DuckDB reference results instead of "
            "running the duckdb engine. Accepts either a full benchmark "
            "directory (its duckdb/q<N>/result.txt files are used) or a "
            "duckdb/ directory itself; validated in place, nothing is "
            "copied. The requested --engine (must be 'gpu') still runs "
            "normally, and validation against the reused results runs "
            "automatically at the end (writing validation.csv), even "
            "without --validation. TPC-H with --uring-provider needs the "
            "CPU reference.json or the run's metadata.json and queries/*.sql."
        ),
    )
    args = p.parse_args()
    if args.result_format is None:
        args.result_format = (
            "fingerprint"
            if args.benchmark == "scale_bench"
            else os.environ.get("TPCH_RESULT_FORMAT", "rows")
        )
    return args


def _result_digest(directory, q):
    with (Path(directory) / query_name(q) / "result.txt").open("rb") as result:
        return hashlib.file_digest(result, "sha256").hexdigest()


def _write_tpch_reference(directory, queries, scale_factor, query_texts, identity):
    """Keep provenance with the CPU rows when only duckdb/ is copied."""
    manifest = {
        "input_identity": identity,
        "scale_factor": scale_factor,
        "query_sha256": {
            str(q): hashlib.sha256(query_texts[query_name(q)].encode()).hexdigest()
            for q in queries
        },
        "result_sha256": {str(q): _result_digest(directory, q) for q in queries},
    }
    (Path(directory) / "reference.json").write_text(
        json.dumps(manifest, indent=2) + "\n"
    )


def _resolve_duckdb_results_dir(
    path,
    queries=None,
    scale_factor=None,
    query_texts=None,
    *,
    strict=False,
    identity=None,
):
    """Resolve --duckdb-results to a directory of q<N>/result.txt files and check integrity."""
    candidate = path
    run_root = path
    if os.path.isdir(os.path.join(path, "duckdb")):
        candidate = os.path.join(path, "duckdb")
    elif os.path.basename(os.path.normpath(path)) == "duckdb":
        run_root = os.path.dirname(os.path.normpath(path))
    if not os.path.isdir(candidate):
        raise SystemExit(f"--duckdb-results directory not found: {candidate}")
    if queries is not None:
        missing = [
            query_name(q)
            for q in queries
            if not os.path.isfile(os.path.join(candidate, query_name(q), "result.txt"))
        ]
        if missing:
            raise SystemExit(
                f"--duckdb-results: missing result.txt for {len(missing)} selected query(ies) "
                f"in {candidate}: {missing[:5]}"
            )
    else:
        count = sum(
            1
            for entry in os.listdir(candidate)
            if entry.startswith("q")
            and os.path.isfile(os.path.join(candidate, entry, "result.txt"))
        )
        if count == 0:
            raise SystemExit(
                f"--duckdb-results: no selected query results found in {candidate}"
            )
    meta_path = Path(run_root) / "metadata.json"
    manifest_path = Path(candidate) / "reference.json"
    ref_queries_dir = Path(run_root) / "queries"
    if scale_factor is not None and query_texts is not None:
        if strict and not (manifest_path.is_file() or meta_path.is_file()):
            raise SystemExit(
                "--duckdb-results: TPC-H provider comparisons require reference.json or metadata.json"
            )
        if not manifest_path.is_file() and not meta_path.is_file():
            log(
                "WARNING: legacy DuckDB reference has no scale factor or dataset provenance"
            )
    for metadata in (meta_path, manifest_path):
        if scale_factor is None or not metadata.is_file():
            continue
        try:
            with metadata.open() as f:
                meta = json.load(f)
            ref_sf = meta.get("scale_factor")
            if strict and ref_sf is None:
                raise SystemExit(
                    f"--duckdb-results: missing scale factor in {metadata}"
                )
            if ref_sf is not None and float(ref_sf) != float(scale_factor):
                raise SystemExit(
                    f"--duckdb-results scale_factor mismatch: reference is SF{ref_sf}, "
                    f"current run is SF{scale_factor} ({metadata})"
                )
            if (
                strict
                and ("input_identity" in meta or metadata == manifest_path)
                and meta.get("input_identity") != identity
            ):
                raise SystemExit(
                    f"--duckdb-results: input identity mismatch ({metadata})"
                )
            for q in queries or ():
                if query_texts is not None and (
                    "query_sha256" in meta or metadata == manifest_path
                ):
                    digest = hashlib.sha256(
                        query_texts[query_name(q)].encode()
                    ).hexdigest()
                    if meta.get("query_sha256", {}).get(str(q)) != digest:
                        raise SystemExit(
                            f"--duckdb-results: SQL mismatch for {query_name(q)} ({metadata})"
                        )
                if "result_sha256" in meta or metadata == manifest_path:
                    if meta.get("result_sha256", {}).get(str(q)) != _result_digest(
                        candidate, q
                    ):
                        raise SystemExit(
                            f"--duckdb-results: result digest mismatch for {query_name(q)}"
                        )
        except Exception as exc:
            raise SystemExit(
                f"--duckdb-results: failed to read {metadata}: {exc}"
            ) from exc
    if queries is not None and query_texts is not None:
        for q in queries:
            qname = query_name(q)
            ref_sql_path = ref_queries_dir / f"{qname}.sql"
            if strict and not manifest_path.is_file() and not ref_sql_path.is_file():
                raise SystemExit(
                    f"--duckdb-results: missing SQL for {qname} ({ref_sql_path})"
                )
            if ref_sql_path.is_file():
                with open(ref_sql_path) as f:
                    ref_sql = f.read().strip().rstrip(";")
                cur_sql = query_texts[qname].strip().rstrip(";")
                if not strict:
                    ref_sql, cur_sql = map(_norm_sql_for_log, (ref_sql, cur_sql))
                if ref_sql != cur_sql:
                    raise SystemExit(
                        f"--duckdb-results SQL mismatch for {qname}: reference SQL in "
                        f"{ref_sql_path} differs from current run SQL (check --scale-factor / Q11 fraction)"
                    )
    return candidate


def _main(args, workload=None):
    if len(sys.argv) > 1 and sys.argv[1] == "--_nsys-s3-child":
        if len(sys.argv) != 9:
            raise SystemExit("Invalid internal nsys S3 invocation")
        _, _, source, qnum, iterations, pin, qdir, compression_plan_dir, query_sql = (
            sys.argv
        )
        global PIN_COMPRESSION_PLAN_DIR
        PIN_COMPRESSION_PLAN_DIR = compression_plan_dir or None
        _run_nsys_s3_child(
            source,
            int(qnum),
            int(iterations),
            pin,
            qdir,
            query_sql,
            os.environ.get("TPCH_RESULT_FORMAT", "rows"),
            os.environ.get("TPCH_PARQUET_COMPRESSION", "snappy"),
        )
        return

    from concurrent_benchmark import (
        check_arguments,
        input_identity,
        uses_concurrent_runner,
    )

    check_arguments(args)
    if workload is None and args.scale_factor is None:
        log(
            "WARNING: --scale-factor was not provided; defaulting to SF1. "
            "Pass the dataset's scale factor so Q11 uses 0.0001 / SF."
        )
        args.scale_factor = "1"
    try:
        query_texts = (
            workload.query_texts()
            if workload
            else queries_for_scale_factor(args.scale_factor)
        )
        scale_factor = (
            None if workload else scale_factor_metadata_value(args.scale_factor)
        )
    except ValueError as exc:
        raise SystemExit(f"--scale-factor: {exc}") from exc
    source = args.input
    s3_input = None
    if args.data_source == "duckdb":
        if is_s3_input(source):
            raise SystemExit("S3 --input currently supports --data-source parquet only")
        if not os.path.isfile(source):
            raise SystemExit(
                f"--data-source duckdb requires --input to be a .duckdb file; "
                f"got {source!r}"
            )
    elif args.data_source == "iceberg":
        global CATALOG_SETUP_PATH
        if not args.catalog_setup or not os.path.isfile(args.catalog_setup):
            raise SystemExit(
                "--data-source iceberg requires --catalog-setup <sql file>"
            )
        if not re.fullmatch(r"\w+\.\w+", source):
            raise SystemExit(
                f"--data-source iceberg requires --input catalog.schema; got {source!r}"
            )
        if (
            args.pin != "none"
            or args.precmd != "none"
            or args.nsys_profile
            or uses_concurrent_runner(args)
        ):
            raise SystemExit(
                "--data-source iceberg supports serial runs without --pin or --precmd"
            )
        CATALOG_SETUP_PATH = os.path.abspath(args.catalog_setup)
    elif is_s3_input(source):
        s3_input = S3Input(source)
    elif not os.path.isdir(source):
        raise SystemExit(
            f"--data-source parquet requires --input to be a parquet directory "
            f"or an s3:// prefix; got {source!r}"
        )
    queries = workload.queries if workload else parse_query_spec(args.queries)
    if args.iterations < 1 or not queries or len(set(queries)) != len(queries):
        raise SystemExit(
            "Select at least one distinct query and a positive iteration count"
        )
    engine_modes = resolve_engine_modes(args.engine)
    output_root = args.output or DEFAULT_OUTPUT_ROOT
    os.environ["TPCH_RESULT_FORMAT"] = args.result_format
    os.environ["TPCH_PARQUET_COMPRESSION"] = args.parquet_compression
    if args.result_format == "parquet" and args.duckdb_results:
        raise SystemExit(
            "--duckdb-results reuse is currently supported for text results only"
        )

    if args.pin != "none" and args.engine == "cpu":
        raise SystemExit("--pin is Sirius-only; cannot be combined with --engine cpu")

    duckdb_results_dir = None
    provider_comparison = workload is None and args.uring_provider is not None
    if args.duckdb_results:
        if args.engine != "gpu":
            raise SystemExit(
                "--duckdb-results reuses DuckDB results in place of running them; "
                "--engine must be 'gpu' (got: " + args.engine + ")"
            )
        duckdb_results_dir = _resolve_duckdb_results_dir(
            args.duckdb_results,
            queries,
            scale_factor=scale_factor,
            query_texts=query_texts,
            strict=provider_comparison,
            identity=input_identity(args) if provider_comparison else None,
        )

    # Plan files apply at pin time, so they need pinned input, and a directory
    # naming no TPC-H table would change nothing.
    if args.compression_plan_dir:
        if args.pin == "none":
            raise SystemExit(
                "--compression-plan-dir needs a pinned tier (--pin gpu|host)"
            )
        plan_dir = os.path.abspath(args.compression_plan_dir)
        if not os.path.isdir(plan_dir):
            raise SystemExit(f"--compression-plan-dir not found: {plan_dir}")
        plan_stems = {os.path.splitext(f)[0] for f in os.listdir(plan_dir)}
        tables = getattr(workload, "tables", TPCH_TABLES)
        if not any(t in plan_stems for t in tables):
            raise SystemExit(
                f"No plan file in {plan_dir} names a {args.benchmark} table; plan "
                "files are <table>.<ext>"
            )
        PIN_COMPRESSION_PLAN_DIR = plan_dir

    if s3_input is not None and args.pin != "none":
        s3_input.pin_globs()  # fail before launching a benchmark if pinning is ambiguous

    if args.validation and args.engine != "both" and not duckdb_results_dir:
        raise SystemExit(
            "--validation requires --engine both, or --duckdb-results with --engine gpu "
            "(needs both result sets to compare)"
        )
    do_validate = args.validation or duckdb_results_dir is not None

    precmd = args.precmd
    if args.nsys_profile:
        if precmd != "none":
            raise SystemExit("--nsys-profile cannot be combined with --precmd")
        log("WARNING: --nsys-profile is deprecated; use --precmd nsys")
        precmd = "nsys"
    uses_precmd = precmd != "none"
    if uses_precmd:
        if args.engine != "gpu":
            raise SystemExit(f"--precmd {precmd} requires --engine gpu")
        if do_validate:
            raise SystemExit(
                f"--precmd {precmd} is incompatible with validation and --duckdb-results"
            )
        if args.duckdb_profiling:
            raise SystemExit(
                f"--precmd {precmd} is incompatible with --duckdb-profiling"
            )
        # External runners drive subprocesses with their own cache behaviour, so
        # silently applying a profile would be a lie in the metadata.
        if args.profile is not None:
            raise SystemExit(
                f"--precmd {precmd} has its own execution model; --profile "
                "does not apply to it"
            )
        if args.mode is not None:
            raise SystemExit(
                f"--precmd {precmd} has its own execution model; --mode "
                "does not apply to it"
            )
        if s3_input is not None and precmd == "gdb":
            raise SystemExit("--precmd gdb does not yet support S3 input")

    config_path = (args.config or "").strip()
    # A --config that points nowhere must fail loudly: otherwise the run quietly
    # falls back to Sirius defaults (derive_profile_config and the precmd/no-profile
    # paths both treat a missing file as "no config"), producing a plausible but
    # wrong number. Validate here so it applies to every path, not just the
    # cache-override branch of check_profile_sanity.
    if config_path and not os.path.isfile(config_path):
        raise SystemExit(f"--config file not found: {config_path}")

    # No --profile means change nothing: the profile is inert and the config
    # below is left exactly as the user wrote it.
    profile = PROFILES[args.profile] if args.profile is not None else DEFAULT_PROFILE
    if uses_concurrent_runner(args):
        profile = {
            **profile,
            "summary": "shared cache, no resets; query order follows --stream-order; union pin only",
        }
    # --mode overrides ordering and the drop placement, and forces a cache drop
    # at that placement (its defining property). Any cache mode/eviction the
    # profile asked for is kept.
    if args.mode is not None:
        mode_props = MODE_PROFILES[args.mode]
        profile = {
            **profile,
            "ordering": mode_props["ordering"],
            "drop_scope": mode_props["drop_scope"],
            "drop_os_cache_between": True,
            "reset_cache_between": True,
            "summary": f"mode={args.mode}: {mode_props['summary']}",
        }
    cache_overrides = {} if uses_precmd else cache_overrides_for(args.profile, args.pin)
    uring_overrides = (
        {"provider": args.uring_provider} if args.uring_provider is not None else {}
    )
    if not uses_precmd:
        label = args.mode or args.profile or "(unset)"
        log(f"Profile:       {label} — {profile['summary']}")
        if cache_overrides or uring_overrides:
            log("Checking profile sanity")
            check_profile_sanity(
                args.profile,
                cache_overrides,
                config_path,
                args.engine,
                args.pin,
                source,
                uring_overrides=uring_overrides,
            )

    if args.pin != "none":
        os.environ["SIRIUS_PIN_TIER"] = args.pin

    # External runners do not apply a profile, so label the run with
    # the wrapper rather than misattributing it to a cache profile.
    profile_label = (
        precmd
        if uses_precmd
        else ("_".join(filter(None, (args.profile, args.mode))) or "default")
    )
    benchmark_dir, runtime_csv, log_dir = setup_benchmark_dir(
        output_root,
        profile_label,
        args.iterations,
        args.engine,
        queries,
        config_path,
        args.pin,
        scale_factor,
        query_texts,
        name=args.name,
        precmd=precmd,
        data_source=args.data_source,
        duckdb_results_source=duckdb_results_dir,
        concurrency=args.concurrency,
        concurrency_mode=args.concurrency_mode,
        benchmark=args.benchmark,
        uring_provider=args.uring_provider,
    )
    if workload is not None:
        log(f"Preparing {args.benchmark} inputs outside query timing")
        workload.prepare(benchmark_dir)
    os.environ["SIRIUS_LOG_DIR"] = log_dir
    # Have Sirius write the configuration it resolved at startup.
    os.environ["SIRIUS_WRITE_EFFECTIVE_CONFIG"] = os.path.join(
        benchmark_dir, "resolved_config.yaml"
    )
    if uses_concurrent_runner(args):
        runtime_csv = os.path.join(benchmark_dir, "csv", "concurrent_runtimes.csv")
    with open(os.path.join(benchmark_dir, "result_mode.json"), "w") as result_mode:
        json.dump(
            {
                "format": args.result_format,
                "parquet_compression": args.parquet_compression,
                "timing": (
                    "query_and_export" if args.result_format == "parquet" else "query"
                ),
                "gpu_fallback_allowed": False,
                "validation_scope": (
                    "count and scalar sums; nested outputs excluded"
                    if args.result_format == "fingerprint"
                    else "full output"
                ),
            },
            result_mode,
            indent=2,
        )

    # Set before any connection opens: Sirius reads SIRIUS_CONFIG_FILE at LOAD.
    if not cache_overrides and not uring_overrides:
        if config_path:
            os.environ["SIRIUS_CONFIG_FILE"] = config_path
        else:
            log(
                "SIRIUS_CONFIG_FILE not set and --config not provided — "
                "running with Sirius default configuration."
            )
    else:
        log("Deriving effective Sirius config")
        config_path = derive_profile_config(
            cache_overrides,
            config_path,
            benchmark_dir,
            uring_overrides=uring_overrides,
        )
        os.environ["SIRIUS_CONFIG_FILE"] = config_path

    log(f"Source:        {source}")
    log(f"Data source:   {args.data_source}")
    log(
        f"Result format: {args.result_format}; Parquet codec: {args.parquet_compression}"
    )
    log(f"Profile:       {profile_label}")
    log(f"Mode:          {args.mode or '(unset)'}")
    log(f"Iterations:    {args.iterations}")
    log(f"Engine:        {args.engine}")
    log(f"Scale factor:  {scale_factor}")
    log(f"Queries:       {queries}")
    log(f"Config:        {config_path or '(default)'}")
    log(f"Pin:           {args.pin}")
    if PIN_COMPRESSION_PLAN_DIR:
        log(f"Compression plans: {PIN_COMPRESSION_PLAN_DIR}")
    log(f"DuckDB profiling: {args.duckdb_profiling}")
    log(f"Pre-command:   {precmd}")
    log(f"Benchmark dir: {benchmark_dir}")
    log(f"Runtime CSV:   {runtime_csv}")
    log(f"Log dir:       {log_dir}")

    if uses_concurrent_runner(args):
        from concurrent_benchmark import supervise

        raise SystemExit(
            supervise(
                args,
                benchmark_dir,
                config_path,
                do_validate,
                duckdb_results_dir,
                PIN_COMPRESSION_PLAN_DIR,
            )
        )

    log("Dropping OS page cache")
    drop_os_cache(
        source, args.data_source, **({"workload": workload} if workload else {})
    )
    with open(runtime_csv, "w", newline="") as f:
        writer = RuntimeCsv(csv.writer(f), len(queries))
        writer.result_format = args.result_format
        writer.parquet_compression = args.parquet_compression
        writer.workload = workload
        writer.writerow(["engine", "query", "iteration", "runtime_s"])
        f.flush()
        if precmd == "nsys":
            run_nsys_profile(
                queries,
                source,
                args.iterations,
                writer,
                benchmark_dir=benchmark_dir,
                pin=args.pin,
                query_texts=query_texts,
                config_path=config_path,
                query_timeout=args.query_timeout,
                data_source=args.data_source,
                s3_input=s3_input,
            )
        elif precmd == "gdb":
            run_gdb(
                queries,
                source,
                args.iterations,
                writer,
                benchmark_dir=benchmark_dir,
                pin=args.pin,
                query_texts=query_texts,
                config_path=config_path,
                query_timeout=args.query_timeout,
                data_source=args.data_source,
            )
        else:
            RUNNERS[profile["ordering"]](
                source,
                queries,
                engine_modes,
                args.iterations,
                writer,
                benchmark_dir=benchmark_dir,
                pin=args.pin,
                profile=profile,
                query_texts=query_texts,
                data_source=args.data_source,
                duckdb_profiling=args.duckdb_profiling,
                pin_after_iteration=args.pin_after_iteration,
                s3_input=s3_input,
                keep_going=args.keep_going,
            )
        writer.write_totals()

    log("Benchmark run complete")

    # split_sirius_log post-processes the combined daily-sink log produced by
    # the long-running Python connection. External runners already isolate each
    # query under <bench>/sirius/q<N>/log_dir/.
    logged_queries = None
    if not uses_precmd and any(use_gpu for _, use_gpu in engine_modes):
        logged_queries = dict(query_texts)
        if workload is not None:
            if args.result_format == "fingerprint":
                logged_queries.update(
                    {
                        q: d["fingerprint_sql"]
                        for q, d in workload.query_metadata.items()
                    }
                )
            # Include the complete iterative algorithm, starting at its first
            # explicit GPU SELECT rather than just the final summary SELECT.
            if "bfs" in queries:
                logged_queries["bfs"] = (
                    "CREATE OR REPLACE TABLE scale_next_bfs_visited AS SELECT * FROM "
                    "gpu_execution('SELECT 1000::BIGINT AS vertex, 0::INTEGER AS distance')"
                )
            if "pagerank" in queries:
                logged_queries["pagerank"] = (
                    "CREATE OR REPLACE TABLE scale_next_pr_sample AS SELECT * FROM "
                    "gpu_execution('SELECT col_b, col_d FROM table_a LIMIT 10000')"
                )
        split_sirius_log(
            log_dir, benchmark_dir, queries, args.iterations, logged_queries
        )

    if do_validate:
        log("Starting validation")
        duckdb_dir_for_validation = duckdb_results_dir or os.path.join(
            benchmark_dir, "duckdb"
        )
        if args.result_format == "parquet":
            results = {}
            for qnum in queries:
                try:
                    compare_exports(
                        os.path.join(benchmark_dir, "sirius", query_name(qnum)),
                        os.path.join(duckdb_dir_for_validation, query_name(qnum)),
                    )
                    results[qnum] = {"status": "success"}
                except Exception as exc:
                    results[qnum] = {"status": "validation", "detail": str(exc)}
        else:

            def fetch_boundary(sql, params):
                with open_connection(
                    source,
                    gpu_execution=False,
                    data_source=args.data_source,
                    s3_input=s3_input,
                ) as cpu:
                    return cpu.execute(sql, params).fetchall()

            statuses = {}
            results = validate(
                os.path.join(benchmark_dir, "sirius"),
                duckdb_dir_for_validation,
                queries,
                query_texts=query_texts,
                iterations=args.iterations,
                fetch_boundary=fetch_boundary,
                iteration_results=statuses,
                **({"workload": workload} if workload else {}),
            )
            if workload is None:
                with (Path(benchmark_dir) / "csv" / "validation_iterations.csv").open(
                    "w", newline=""
                ) as f:
                    writer_it = csv.writer(f)
                    writer_it.writerow(["query", "iteration", "status"])
                    for q in queries:
                        for it in range(args.iterations):
                            writer_it.writerow(
                                [query_name(q), it, statuses.get((q, it), "error")]
                            )
        validation_csv = os.path.join(benchmark_dir, "validation.csv")
        with open(validation_csv, "w", newline="") as f:
            csv_writer = csv.writer(f)
            csv_writer.writerow(["query", "status"])
            for qnum in queries:
                status = results.get(qnum, {}).get("status", "error")
                csv_writer.writerow(
                    [f"Q{qnum}" if isinstance(qnum, int) else qnum, status]
                )
        log(f"Wrote {validation_csv}")
        log("Validation complete")

    print_runtime_summary(runtime_csv)
    log(f"Wrote {write_comparison(benchmark_dir)}")
    failures = getattr(writer, "failures", 0)
    if not uses_precmd and any(use_gpu for _, use_gpu in engine_modes):
        effective_provider = _resolve_effective_provider(
            args.uring_provider, benchmark_dir, config_path
        )
        # scale_bench graph workloads (bfs/pagerank) invoke gpu_execution(...) CTAS
        # rather than transparent PhysicalSiriusExecution; --result-format parquet
        # wraps each SELECT in COPY (...) TO ... so raw SELECT SQL does not match
        # QueryBegin verbatim.
        transparent_queries = [
            q
            for q in queries
            if not (workload is not None and query_name(q) in ("bfs", "pagerank"))
        ]
        if transparent_queries:
            audit_sirius_logs(
                log_dir,
                benchmark_dir,
                expected_runs=len(transparent_queries) * args.iterations,
                expected_provider=effective_provider,
                queries=transparent_queries,
                query_texts=(
                    None if args.result_format == "parquet" else logged_queries
                ),
                require_backend_bytes=(
                    args.pin == "none"
                    and args.data_source == "parquet"
                    and not is_s3_input(source)
                ),
                allow_shortfall=(failures > 0),
            )
    if failures:
        raise SystemExit(
            f"{failures} query run(s) failed under --keep-going; see error.txt "
            f"under {benchmark_dir}"
        )
    if not uses_precmd and not uses_concurrent_runner(args):
        verify_runtime_completeness(
            runtime_csv,
            [name for name, _ in engine_modes],
            queries,
            args.iterations,
        )
    if do_validate and any(r["status"] != "success" for r in results.values()):
        raise SystemExit(
            f"{args.benchmark} validation failed; inspect {validation_csv}"
        )
    if (
        workload is None
        and args.result_format == "rows"
        and args.engine in ("cpu", "both")
    ):
        _write_tpch_reference(
            Path(benchmark_dir) / "duckdb",
            queries,
            scale_factor,
            query_texts,
            input_identity(args),
        )


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "--_nsys-s3-child":
        return _main(None)
    args = parse_args()
    if args.benchmark == "scale_bench":
        from scale_bench import ScaleBench, check_arguments

        try:
            queries = check_arguments(args)
        except ValueError as exc:
            raise SystemExit(str(exc)) from exc
        with ScaleBench(args.input, queries, args.temp_dir) as workload:
            workload.iterations = args.iterations
            return _main(args, workload)
    if args.benchmark == "tpcds":
        from tpcds_workload import Tpcds, check_arguments

        if args.temp_dir is not None:
            raise SystemExit(
                "--temp-dir currently applies only to --benchmark scale_bench"
            )
        try:
            queries = check_arguments(args)
            workload = Tpcds(args.input, queries, args.data_source)
        except (ValueError, FileNotFoundError, RuntimeError, duckdb.Error) as exc:
            raise SystemExit(str(exc)) from exc
        workload.iterations = args.iterations
        return _main(args, workload)
    if args.temp_dir is not None:
        raise SystemExit("--temp-dir currently applies only to --benchmark scale_bench")
    if args.result_format == "fingerprint":
        raise SystemExit(
            "--result-format fingerprint currently applies only to --benchmark scale_bench"
        )
    return _main(args)


if __name__ == "__main__":
    main()
