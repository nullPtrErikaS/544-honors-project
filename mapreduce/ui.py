"""Web UI: learn the pipeline, browse the code, and drive the cluster from one local page.

Run it on the host, next to the CLI, and open the address it prints:

    python -m mapreduce.ui [--port 8544] [--boss localhost:5440] [--open]

The page has three views:

* **Pipeline** runs a job on a small input *inside this process*, with the real split, map,
  partition, combine, merge, and reduce code, and returns every intermediate step for the
  page to draw. It needs no cluster.
* **Code** shows the project's own source files, with a guided tour of the key functions.
* **Cluster** talks to the boss over gRPC through the same :class:`Client` as the CLI:
  workers, jobs, task timelines, uploads, and submissions. Jobs started in a terminal show
  up here, and jobs started here can be followed with ``python -m mapreduce.client``.

Like the boss, this server runs job code (job files from this repository), so it is built
for one person on one machine. It listens on 127.0.0.1 only, rejects requests whose Host
header is not local (DNS rebinding), and requires a custom header on every POST, which a
page on another site cannot send without a CORS preflight that this server never approves.
"""

from __future__ import annotations

import argparse
import ast
import contextlib
import json
import os
import tempfile
import traceback
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import grpc
from google.protobuf import json_format

from mapreduce import jobcode, kv, storage
from mapreduce.client import DEFAULT_BOSS, Client, status_to_dict
from mapreduce.jobcode import JobFunctions, pairs
from mapreduce.local import run_local
from mapreduce.splits import Segment, compute_splits
from mapreduce.tasks import run_map_task, run_reduce_task

REPO = Path(__file__).resolve().parent.parent
STATIC = Path(__file__).resolve().parent / "ui_static"
DEFAULT_PORT = 8544

STATIC_TYPES = {
    "index.html": "text/html; charset=utf-8",
    "app.js": "text/javascript; charset=utf-8",
    "style.css": "text/css; charset=utf-8",
}
SECURITY_HEADERS = {
    # Scripts, styles, and fetches only from this server; no inline code, no framing.
    "Content-Security-Policy": (
        "default-src 'self'; img-src 'self' data:; frame-ancestors 'none'; "
        "base-uri 'none'; form-action 'none'"
    ),
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Cache-Control": "no-store",
}

# What the Code view may show: the project's own code, docs, config, and example data.
SOURCE_DIRS = ("mapreduce", "examples", "tests", "scripts", "bench")
SOURCE_TOP_LEVEL = (
    "README.md",
    "design.md",
    "Dockerfile",
    "docker-compose.yml",
    "pyproject.toml",
    "requirements.txt",
    "requirements-dev.txt",
    ".github/workflows/ci.yml",
)
SOURCE_SUFFIXES = {".py", ".proto", ".sh", ".txt", ".md", ".yml", ".toml"}
GENERATED = {"mapreduce/mr_pb2.py", "mapreduce/mr_pb2_grpc.py", "mapreduce/mr_pb2.pyi"}
JOB_DIRS = ("examples/jobs",)
SAMPLE_DIR = "examples/data/sample"

MAX_BODY = 1 << 20  # largest POST body accepted
MAX_TEXT = 100_000  # characters of typed input the pipeline view runs on
MAX_MAPS = 12
MAX_REDUCES = 6  # the page colors reduce tasks with six categorical hues
MAX_ROWS = 400  # items per list returned to the page
MAX_VALUES = 40  # values shown per reduce group
MAX_CAT = 256 << 10  # bytes of a storage file the page previews

# Reconnect to a restarted boss within ~2 s instead of gRPC's default backoff (up to 2 min).
CHANNEL_OPTIONS = [
    ("grpc.initial_reconnect_backoff_ms", 500),
    ("grpc.max_reconnect_backoff_ms", 2000),
]
GRPC_HTTP_STATUS = {
    grpc.StatusCode.INVALID_ARGUMENT: 400,
    grpc.StatusCode.NOT_FOUND: 404,
    grpc.StatusCode.ALREADY_EXISTS: 409,
    grpc.StatusCode.FAILED_PRECONDITION: 409,
    grpc.StatusCode.UNAVAILABLE: 503,
}


class ApiError(Exception):
    """A request the page made can't be served; ``status`` is the HTTP status to send."""

    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


# ---------------------------------------------------------------------- source files


def source_files() -> list[str]:
    """Repository-relative paths of every file the Code view may show, sorted."""
    found = {rel for rel in SOURCE_TOP_LEVEL if (REPO / rel).is_file()}
    for top in SOURCE_DIRS:
        for path in (REPO / top).rglob("*"):
            parts = path.relative_to(REPO).parts
            rel = "/".join(parts)
            if (
                path.is_file()
                and path.suffix in SOURCE_SUFFIXES
                and rel not in GENERATED
                and not any(p.startswith(".") or p == "__pycache__" for p in parts)
            ):
                found.add(rel)
    return sorted(found)


def job_files() -> list[str]:
    """Job files the page can run or submit."""
    return [f for f in source_files() if f.endswith(".py") and f.rsplit("/", 1)[0] in JOB_DIRS]


def read_source(rel: str) -> str:
    # An exact match against the list, so no spelling of a path can reach anything else.
    if rel not in source_files():
        raise ApiError(f"not a project source file: {rel}", 404)
    return (REPO / rel).read_text(encoding="utf-8", errors="replace")


def outline(source: str) -> list[dict[str, Any]]:
    """Functions and classes, and the methods inside classes, with their line ranges."""
    try:
        tree = ast.parse(source)
    except SyntaxError:
        return []
    defs = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
    symbols: list[dict[str, Any]] = []

    def add(node: ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef, prefix: str) -> None:
        start = min([node.lineno, *(d.lineno for d in node.decorator_list)])
        symbols.append(
            {
                "name": prefix + node.name,
                "kind": "class" if isinstance(node, ast.ClassDef) else "function",
                "start": start,
                "end": node.end_lineno,
            }
        )

    for node in tree.body:
        if isinstance(node, defs):
            add(node, "")
            if isinstance(node, ast.ClassDef):
                for child in node.body:
                    if isinstance(child, defs):
                        add(child, f"{node.name}.")
    return symbols


# ---------------------------------------------------------------------- pipeline view


def simulate(
    job_rel: str, text: str | None, maps: int, reduces: int, combiner: bool
) -> dict[str, Any]:
    """Run ``job_rel`` on the sample files (or on ``text``) and record every step.

    It calls the same functions as the workers (:func:`compute_splits`,
    :func:`run_map_task`, :func:`run_reduce_task`) in a temporary storage root, so the page
    shows what the cluster does, and it checks the result against :func:`run_local`.
    """
    if job_rel not in job_files():
        raise ApiError(f"unknown job file: {job_rel}")
    if not (1 <= maps <= MAX_MAPS and 1 <= reduces <= MAX_REDUCES):
        raise ApiError(f"use 1-{MAX_MAPS} map tasks and 1-{MAX_REDUCES} reduce tasks")
    if text is not None and len(text) > MAX_TEXT:
        raise ApiError(f"the input text is limited to {MAX_TEXT:,} characters")
    if text is None:
        inputs = {p.name: p.read_bytes() for p in sorted((REPO / SAMPLE_DIR).iterdir())}
    else:
        inputs = {"your-text.txt": text.encode("utf-8")}
    job = jobcode.load_job((REPO / job_rel).read_text(encoding="utf-8"), job_rel)

    with tempfile.TemporaryDirectory(prefix="mr-ui-") as tmp:
        root = Path(tmp)
        (root / "inputs").mkdir()
        for name, data in inputs.items():
            (root / "inputs" / name).write_bytes(data)
        files = storage.list_input_files(root, "inputs")
        splits = compute_splits(files, maps)
        file_views = [_file_view(root, rel, size, splits) for rel, size in files]
        map_dirs, map_tasks = _run_maps(job, root, splits, reduces, combiner)
        reduce_tasks, output = _run_reduces(job, map_dirs, reduces, root / "out")
        expected = run_local(job, root, "inputs")

    total = sum(size for _, size in files)
    return {
        "job": job_rel,
        "maps": maps,
        "reduces": reduces,
        "has_combiner": job.combiner is not None,
        "combiner": combiner and job.combiner is not None,
        "total_bytes": total,
        "bounds": [i * total // maps for i in range(maps + 1)],
        "files": file_views,
        "map_tasks": map_tasks,
        "reduce_tasks": reduce_tasks,
        "shuffle": [[p["count"] for p in t["partitions"]] for t in map_tasks],
        "totals": {
            "files": len(files),
            "bytes": total,
            "lines": sum(f["line_count"] for f in file_views),
            "emitted": sum(t["counters"]["map_output_records"] for t in map_tasks),
            "intermediate": sum(t["counters"]["intermediate_records"] for t in map_tasks),
            "groups": sum(r["group_count"] for r in reduce_tasks),
            "output": len(output),
        },
        "matches_local": sorted(output) == sorted(expected),
    }


def _file_view(root: Path, rel: str, size: int, splits: list[list[Segment]]) -> dict[str, Any]:
    """The file's lines, each with its byte offset and the map task that reads it.

    A line belongs to the split its first byte falls in, the rule ``read_segment`` follows.
    """
    owners = [(s.start, s.end, m) for m, split in enumerate(splits) for s in split if s.path == rel]
    raw_lines = storage.resolve(root, rel).read_bytes().split(b"\n")
    if raw_lines[-1] == b"":
        raw_lines.pop()  # a trailing newline ends the last line rather than starting one
    lines, offset = [], 0
    for raw in raw_lines:
        owner = next(m for start, end, m in owners if start <= offset < end)
        text = raw.removesuffix(b"\r").decode("utf-8", errors="replace")
        lines.append({"offset": offset, "map": owner, "text": text})
        offset += len(raw) + 1
    return {"path": rel, "size": size, "lines": lines[:MAX_ROWS], "line_count": len(lines)}


def _trace_mapper(job: JobFunctions, trace: list[dict[str, Any]], reduces: int) -> JobFunctions:
    """``job`` with a mapper that also records each input line and the pairs it emitted,
    tagged with the reduce task each pair is partitioned to."""

    def mapper(key: Any, value: Any) -> list[tuple[Any, Any]]:
        emitted = list(pairs(job.mapper(key, value), "mapper"))
        if len(trace) < MAX_ROWS:
            routed = [[k, v, kv.partition(kv.encode_key(k), reduces)] for k, v in emitted]
            trace.append({"file": key, "line": value, "pairs": routed})
        return emitted

    return JobFunctions(mapper, job.reducer, job.combiner)


def _trace_reducer(job: JobFunctions, trace: list[dict[str, Any]]) -> JobFunctions:
    """``job`` with a reducer that also records each key, its values, and the output lines.

    The real :func:`run_reduce_task` still does the merging and grouping and calls it."""

    def reducer(key: Any, values: Any) -> list[tuple[Any, Any]]:
        values = list(values)
        emitted = list(pairs(job.reducer(key, iter(values)), "reducer"))
        if len(trace) < MAX_ROWS:
            trace.append(
                {
                    "key": key,
                    "values": values[:MAX_VALUES],
                    "count": len(values),
                    "output": [kv.format_output(k, v).rstrip("\n") for k, v in emitted],
                }
            )
        return emitted

    return JobFunctions(job.mapper, reducer, job.combiner)


def _run_maps(
    job: JobFunctions, root: Path, splits: list[list[Segment]], reduces: int, combiner: bool
) -> tuple[list[Path], list[dict[str, Any]]]:
    (root / "maps").mkdir()
    map_dirs, views = [], []
    for m, segments in enumerate(splits):
        trace: list[dict[str, Any]] = []
        out_dir = root / "maps" / f"m{m}"
        traced = _trace_mapper(job, trace, reduces)
        counters = run_map_task(traced, root, segments, reduces, out_dir, use_combiner=combiner)
        partitions = []
        for p in range(reduces):
            records = list(kv.read_run(out_dir / kv.partition_filename(p)))
            shown = [[kv.decode(k), kv.decode(v)] for k, v in records[:MAX_ROWS]]
            partitions.append(
                {"file": kv.partition_filename(p), "count": len(records), "records": shown}
            )
        map_dirs.append(out_dir)
        views.append(
            {
                "index": m,
                "segments": [{"path": s.path, "start": s.start, "end": s.end} for s in segments],
                "lines": trace,
                "line_count": counters["map_input_records"],
                "partitions": partitions,
                "counters": counters,
            }
        )
    return map_dirs, views


def _run_reduces(
    job: JobFunctions, map_dirs: list[Path], reduces: int, out_dir: Path
) -> tuple[list[dict[str, Any]], list[str]]:
    out_dir.mkdir()
    views, output = [], []
    for r in range(reduces):
        groups: list[dict[str, Any]] = []
        out_file = out_dir / kv.output_filename(r)
        counters = run_reduce_task(_trace_reducer(job, groups), map_dirs, r, out_file)
        lines = out_file.read_text(encoding="utf-8").splitlines(keepends=True)
        output += lines
        views.append(
            {
                "index": r,
                "file": kv.output_filename(r),
                "inputs": [str(d.name) for d in map_dirs],
                "groups": groups,
                "group_count": counters["reduce_input_groups"],
                "output": [line.rstrip("\n") for line in lines[:MAX_ROWS]],
                "output_count": len(lines),
                "counters": counters,
            }
        )
    return views, output


# ---------------------------------------------------------------------- JSON API


def _text(args: dict[str, Any], key: str, default: str | None = None) -> str:
    value = args.get(key, default)
    if not isinstance(value, str):
        raise ApiError(f"missing or invalid {key!r}")
    return value


def _int(args: dict[str, Any], key: str) -> int:
    try:
        return int(args[key])
    except (KeyError, TypeError, ValueError):
        raise ApiError(f"missing or invalid {key!r}") from None


def _message(msg: Any) -> dict[str, Any]:
    return json_format.MessageToDict(
        msg, preserving_proto_field_name=True, always_print_fields_with_no_presence=True
    )


class Api:
    """The JSON endpoints. Each takes the query string (GET) or JSON body (POST) as a dict."""

    def __init__(self, boss: str):
        self.client = Client(boss, options=CHANNEL_OPTIONS)

    def close(self) -> None:
        self.client.close()

    def info(self, args: dict[str, Any]) -> dict[str, Any]:
        return {
            "boss": self.client.address,
            "jobs": job_files(),
            "sample": SAMPLE_DIR,
            "limits": {"maps": MAX_MAPS, "reduces": MAX_REDUCES, "text": MAX_TEXT},
        }

    # ---- code view

    def files(self, args: dict[str, Any]) -> dict[str, Any]:
        return {"files": [{"path": f, "size": (REPO / f).stat().st_size} for f in source_files()]}

    def source(self, args: dict[str, Any]) -> dict[str, Any]:
        path = _text(args, "path")
        text = read_source(path)
        return {
            "path": path,
            "text": text,
            "symbols": outline(text) if path.endswith(".py") else [],
        }

    # ---- pipeline view

    def simulate(self, args: dict[str, Any]) -> dict[str, Any]:
        text = args.get("text")
        if text is not None and not isinstance(text, str):
            raise ApiError("'text' must be a string")
        try:
            return simulate(
                _text(args, "job"),
                text,
                _int(args, "maps"),
                _int(args, "reduces"),
                bool(args.get("combiner", True)),
            )
        except (ApiError, jobcode.JobCodeError):
            raise
        except Exception:
            # The job's own code raised: show the end of the traceback, as `status` does.
            raise ApiError("the job raised an error:\n" + traceback.format_exc(limit=-3)) from None

    # ---- cluster view (the same calls the CLI makes)

    def cluster(self, args: dict[str, Any]) -> dict[str, Any]:
        try:
            workers = self.client.workers()
            jobs = self.client.jobs()
        except grpc.RpcError as e:
            if e.code() != grpc.StatusCode.UNAVAILABLE:
                raise
            return {"boss": self.client.address, "reachable": False}
        return {
            "boss": self.client.address,
            "reachable": True,
            "workers": [_message(w) for w in workers],
            "jobs": [status_to_dict(j) for j in jobs],
        }

    def job(self, args: dict[str, Any]) -> dict[str, Any]:
        return status_to_dict(self.client.status(_text(args, "id")))

    def ls(self, args: dict[str, Any]) -> dict[str, Any]:
        path = _text(args, "path", "")
        entries = [
            {"path": f.path, "size": f.size, "is_dir": f.is_dir} for f in self.client.ls(path)
        ]
        return {"path": path, "entries": entries}

    def cat(self, args: dict[str, Any]) -> dict[str, Any]:
        path = _text(args, "path")
        stream = self.client.download(path)
        chunks, size = [], 0
        try:
            for chunk in stream:
                chunks.append(chunk.data)
                size += len(chunk.data)
                if size > MAX_CAT:
                    break
        finally:
            stream.cancel()  # stop the transfer if we broke out early
        data = b"".join(chunks)
        text = data[:MAX_CAT].decode("utf-8", errors="replace")
        return {"path": path, "text": text, "truncated": size > MAX_CAT}

    def upload(self, args: dict[str, Any]) -> dict[str, Any]:
        local, remote = _text(args, "local"), _text(args, "remote")
        path = (REPO / local).resolve()
        if not path.is_relative_to(REPO) or any(
            p.startswith(".") for p in path.relative_to(REPO).parts
        ):
            raise ApiError(
                "the page uploads from inside the project folder only "
                "(put your files in data/, which git ignores), or use the CLI for other paths"
            )
        if not path.exists():
            raise ApiError(f"no such file or directory: {local}", 404)
        reply = self.client.upload(path, remote)
        return {"files": reply.files, "bytes": reply.bytes}

    def submit(self, args: dict[str, Any]) -> dict[str, Any]:
        job = _text(args, "job")
        if job not in job_files():
            raise ApiError(f"unknown job file: {job}")
        job_id = self.client.submit(
            _text(args, "input"),
            _text(args, "output"),
            REPO / job,
            _int(args, "maps"),
            _int(args, "reduces"),
            overwrite=bool(args.get("overwrite", False)),
            speculation=bool(args.get("speculation", True)),
            combiner=bool(args.get("combiner", True)),
        )
        return {"job_id": job_id}


GET_ROUTES = {
    "/api/info": Api.info,
    "/api/files": Api.files,
    "/api/source": Api.source,
    "/api/cluster": Api.cluster,
    "/api/job": Api.job,
    "/api/ls": Api.ls,
    "/api/cat": Api.cat,
}
POST_ROUTES = {
    "/api/simulate": Api.simulate,
    "/api/upload": Api.upload,
    "/api/submit": Api.submit,
}


# ---------------------------------------------------------------------- HTTP server


class UiServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, port: int, api: Api):
        super().__init__(("127.0.0.1", port), Handler)
        self.api = api

    @property
    def port(self) -> int:
        return self.server_address[1]


class Handler(BaseHTTPRequestHandler):
    server: UiServer
    server_version = "mapreduce-ui"

    def do_GET(self) -> None:
        self._handle(post=False)

    def do_POST(self) -> None:
        self._handle(post=True)

    def _handle(self, post: bool) -> None:
        if not self._local_host():
            self._json({"error": "this server only answers requests for 127.0.0.1"}, 403)
            return
        url = urlsplit(self.path)
        route = (POST_ROUTES if post else GET_ROUTES).get(url.path)
        if route is None:
            if post:
                self._json({"error": "not found"}, 404)
            else:
                self._static(url.path)
            return
        try:
            if post:
                if not self._same_site():
                    raise ApiError("cross-site requests are not allowed", 403)
                args = self._body()
            else:
                args = {k: v[-1] for k, v in parse_qs(url.query).items()}
            self._json(route(self.server.api, args))
        except ApiError as e:
            self._json({"error": str(e)}, e.status)
        except jobcode.JobCodeError as e:
            self._json({"error": str(e)}, 400)
        except grpc.RpcError as e:
            if e.code() == grpc.StatusCode.UNAVAILABLE:
                message = (
                    f"cannot reach the boss at {self.server.api.client.address}. "
                    "Is the cluster running? (docker compose up -d)"
                )
            else:
                message = e.details() or str(e.code())
            self._json({"error": message}, GRPC_HTTP_STATUS.get(e.code(), 502))

    def _local_host(self) -> bool:
        """Only answer for our own address, so a DNS-rebound name can't reach the API."""
        port = self.server.port
        allowed = {f"127.0.0.1:{port}", f"localhost:{port}", f"[::1]:{port}"}
        return self.headers.get("Host", "").lower() in allowed

    def _same_site(self) -> bool:
        """POSTs need our header, which another site's page can't add without a preflight
        that this server never approves, and must not name another origin."""
        origin = self.headers.get("Origin")
        expected = f"http://{self.headers.get('Host', '')}"
        return self.headers.get("X-MR-UI") == "1" and origin in (None, expected)

    def _body(self) -> dict[str, Any]:
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            raise ApiError("invalid Content-Length") from None
        if length > MAX_BODY:
            raise ApiError("request body too large", 413)
        try:
            body = json.loads(self.rfile.read(length) or b"{}")
        except (json.JSONDecodeError, UnicodeDecodeError):
            raise ApiError("the request body must be JSON") from None
        if not isinstance(body, dict):
            raise ApiError("the request body must be a JSON object")
        return body

    def _static(self, path: str) -> None:
        if path in ("/", "/index.html"):
            name = "index.html"
        elif path.startswith("/static/"):
            name = path.removeprefix("/static/")
        else:
            name = ""
        if name not in STATIC_TYPES:  # exact names only: nothing else in the folder is served
            self._json({"error": "not found"}, 404)
            return
        self._send(200, (STATIC / name).read_bytes(), STATIC_TYPES[name])

    def _json(self, data: Any, status: int = 200) -> None:
        self._send(status, json.dumps(data).encode(), "application/json; charset=utf-8")

    def _send(self, status: int, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for name, value in SECURITY_HEADERS.items():
            self.send_header(name, value)
        self.end_headers()
        with contextlib.suppress(BrokenPipeError, ConnectionResetError):  # page navigated away
            self.wfile.write(body)

    def log_request(self, code: int | str = "-", size: int | str = "-") -> None:
        if isinstance(code, int) and code >= 400:  # keep the console quiet unless it matters
            super().log_request(code, size)


def make_server(port: int = DEFAULT_PORT, boss: str | None = None) -> UiServer:
    return UiServer(port, Api(boss or os.environ.get("MR_BOSS", DEFAULT_BOSS)))


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Web UI for the MapReduce cluster")
    parser.add_argument("--port", type=int, default=int(os.environ.get("MR_UI_PORT", DEFAULT_PORT)))
    parser.add_argument("--boss", default=os.environ.get("MR_BOSS", DEFAULT_BOSS))
    parser.add_argument("--open", action="store_true", help="open the page in your browser")
    args = parser.parse_args(argv)
    server = make_server(args.port, args.boss)
    url = f"http://127.0.0.1:{server.port}/"
    print(f"MapReduce UI: {url}  (boss {args.boss}; press Ctrl+C to stop)", flush=True)
    if args.open:
        webbrowser.open(url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        server.api.close()


if __name__ == "__main__":
    main()
