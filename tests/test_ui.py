"""The web UI's server.

The pipeline view must show what the cluster really does, so it is checked against the
sequential reference. File access must stay inside the project's own sources, and the HTTP
layer must refuse requests from other sites, since the server can run job code.
"""

from __future__ import annotations

import http.client
import json
import re
import threading

import pytest

from mapreduce import jobcode, mr_pb2, ui
from mapreduce.local import run_local

from .cluster import REPO, LocalCluster, free_port
from .conftest import JOBS, write_corpus

JOB = "examples/jobs/wordcount.py"
POST = {"X-MR-UI": "1"}


def sample_files() -> dict[str, bytes]:
    return {p.name: p.read_bytes() for p in sorted((REPO / ui.SAMPLE_DIR).iterdir())}


# ---------------------------------------------------------------------- pipeline view


@pytest.mark.parametrize("combiner", [True, False])
@pytest.mark.parametrize(("maps", "reduces"), [(1, 1), (3, 2), (ui.MAX_MAPS, ui.MAX_REDUCES)])
@pytest.mark.parametrize("job", ui.job_files())
def test_simulation_matches_the_sequential_reference(tmp_path, job, maps, reduces, combiner):
    sim = ui.simulate(job, None, maps, reduces, combiner)
    assert sim["matches_local"]
    # Check independently too: same input files, same storage paths, sequential run.
    write_corpus(tmp_path, "inputs", sample_files())
    reference = jobcode.load_job((REPO / job).read_text(encoding="utf-8"), job)
    expected = run_local(reference, tmp_path, "inputs")
    shown = [line + "\n" for task in sim["reduce_tasks"] for line in task["output"]]
    assert sorted(shown) == sorted(expected)
    assert sim["totals"]["output"] == len(expected)


def test_each_line_is_read_by_the_map_task_that_owns_it():
    long_line = "a much longer line that is easy to cut in the middle\r\n"
    text = "short\n" + long_line * 5 + "\nno trailing newline"
    sim = ui.simulate(JOB, text, 7, 2, False)
    lines = [line for f in sim["files"] for line in f["lines"]]
    assert [line["text"] for line in lines][:2] == ["short", long_line.rstrip("\r\n")]
    assert len(lines) == sim["totals"]["lines"] == 8
    for task in sim["map_tasks"]:
        read = [entry["line"] for entry in task["lines"]]
        assert read == [line["text"] for line in lines if line["map"] == task["index"]]
    assert sim["matches_local"]


def test_shuffle_counts_add_up():
    sim = ui.simulate(JOB, None, 5, 3, True)
    matrix = sim["shuffle"]
    assert sum(map(sum, matrix)) == sim["totals"]["intermediate"]
    for r, task in enumerate(sim["reduce_tasks"]):
        assert sum(row[r] for row in matrix) == task["counters"]["reduce_input_records"]
    for task in sim["map_tasks"]:  # each pair is in the partition file it was routed to
        for entry in task["lines"]:
            for key, _, r in entry["pairs"]:
                assert any(k == key for k, _ in task["partitions"][r]["records"])


def test_combiner_shrinks_the_intermediate_data():
    with_combiner = ui.simulate(JOB, None, 4, 2, True)["totals"]
    without = ui.simulate(JOB, None, 4, 2, False)["totals"]
    assert with_combiner["emitted"] == without["emitted"] == without["intermediate"]
    assert with_combiner["intermediate"] < without["intermediate"]
    assert not ui.simulate("examples/jobs/inverted_index.py", None, 2, 2, True)["has_combiner"]


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"job_rel": "mapreduce/ui.py"}, "unknown job"),
        ({"job_rel": "../outside.py"}, "unknown job"),
        ({"maps": 0}, "map tasks"),
        ({"reduces": ui.MAX_REDUCES + 1}, "reduce tasks"),
        ({"text": "x" * (ui.MAX_TEXT + 1)}, "limited"),
    ],
)
def test_simulation_rejects_bad_requests(change, message):
    args = {"job_rel": JOB, "text": None, "maps": 2, "reduces": 2, "combiner": True} | change
    with pytest.raises(ui.ApiError, match=message):
        ui.simulate(**args)


# ---------------------------------------------------------------------- code view


def test_only_project_sources_are_served():
    files = ui.source_files()
    assert {"mapreduce/kv.py", "README.md", "examples/jobs/wordcount.py"} <= set(files)
    assert not any(
        f.startswith((".venv/", ".git/")) or "__pycache__" in f or "mr_pb2" in f for f in files
    )
    for bad in (
        "../README.md",
        "/etc/passwd",
        "mapreduce/../README.md",
        "mapreduce\\kv.py",
        ".git/config",
        "mapreduce/mr_pb2.py",
    ):
        with pytest.raises(ui.ApiError):
            ui.read_source(bad)


def test_outline_finds_functions_classes_and_methods():
    source = (REPO / "mapreduce" / "scheduler.py").read_text(encoding="utf-8")
    symbols = {s["name"]: s for s in ui.outline(source)}
    straggler = symbols["Scheduler._straggler"]
    assert source.splitlines()[straggler["start"] - 1].strip().startswith("def _straggler")
    assert straggler["end"] > straggler["start"]
    assert symbols["Scheduler"]["kind"] == "class"
    assert ui.outline("def broken(:\n") == []


def test_every_code_reference_in_the_page_exists():
    """The tour and the pipeline's "In the code" chips name functions; keep them valid."""
    script = (ui.STATIC / "app.js").read_text(encoding="utf-8")
    refs = set(re.findall(r'"((?:mapreduce|examples|tests)/[\w/]+\.py)(?:::([\w.]+))?"', script))
    refs |= {(job, fn) for job in ui.job_files() for fn in ("mapper", "reducer")}  # `${sim.job}`
    assert len(refs) > 30
    for path, symbol in sorted(refs):
        assert path in ui.source_files(), path
        if symbol:
            names = {s["name"] for s in ui.outline(ui.read_source(path))}
            assert symbol in names, f"{path}::{symbol} no longer exists"


# ---------------------------------------------------------------------- HTTP layer


def request(server, method, path, body=None, headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", server.port, timeout=60)
    sent = {"Host": f"127.0.0.1:{server.port}", **(headers or {})}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        sent["Content-Type"] = "application/json"
    try:
        conn.request(method, path, body=data, headers=sent)
        resp = conn.getresponse()
        return resp, resp.read()
    finally:
        conn.close()


def start(boss: str) -> ui.UiServer:
    server = ui.make_server(port=0, boss=boss)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def stop(server: ui.UiServer) -> None:
    server.shutdown()
    server.server_close()
    server.api.close()


@pytest.fixture
def server():
    srv = start(f"127.0.0.1:{free_port()}")  # nothing listens there: the boss is "down"
    yield srv
    stop(srv)


def test_page_and_assets_are_served_with_a_strict_policy(server):
    resp, body = request(server, "GET", "/")
    assert resp.status == 200
    assert b'src="/static/app.js"' in body
    assert "default-src 'self'" in resp.getheader("Content-Security-Policy")
    assert resp.getheader("X-Frame-Options") == "DENY"
    for name in ("app.js", "style.css"):
        assert request(server, "GET", f"/static/{name}")[0].status == 200
    for path in ("/static/../ui.py", "/static/%2e%2e/ui.py", "/static/", "/mapreduce/ui.py"):
        assert request(server, "GET", path)[0].status == 404


def test_a_foreign_host_header_is_refused(server):
    # A DNS-rebinding page reaches 127.0.0.1 under its own name.
    resp, _ = request(server, "GET", "/api/info", headers={"Host": f"evil.example:{server.port}"})
    assert resp.status == 403


def test_posts_need_the_custom_header_and_a_local_origin(server):
    body = {"job": JOB, "maps": 2, "reduces": 2}
    assert request(server, "POST", "/api/simulate", body)[0].status == 403
    foreign = {**POST, "Origin": "http://evil.example"}
    assert request(server, "POST", "/api/simulate", body, foreign)[0].status == 403
    local = {**POST, "Origin": f"http://127.0.0.1:{server.port}"}
    resp, payload = request(server, "POST", "/api/simulate", body, local)
    assert resp.status == 200
    assert json.loads(payload)["matches_local"]


def test_errors_come_back_as_json(server):
    bad_job = {"job": "nope.py", "maps": 1, "reduces": 1}
    resp, payload = request(server, "POST", "/api/simulate", bad_job, POST)
    assert resp.status == 400
    assert "unknown job" in json.loads(payload)["error"]
    assert request(server, "GET", "/api/source?path=../pyproject.toml")[0].status == 404
    resp, payload = request(server, "GET", "/api/source?path=mapreduce/kv.py")
    assert resp.status == 200
    assert any(s["name"] == "partition" for s in json.loads(payload)["symbols"])


def test_an_unreachable_boss_is_reported_not_raised(server):
    resp, payload = request(server, "GET", "/api/cluster")
    assert resp.status == 200
    assert json.loads(payload)["reachable"] is False
    resp, payload = request(server, "GET", "/api/ls?path=")
    assert resp.status == 503
    assert "cannot reach the boss" in json.loads(payload)["error"]


def test_the_page_drives_a_real_cluster(tmp_path):
    cluster = LocalCluster(tmp_path, num_workers=2)
    server = start(cluster.address)
    try:
        upload = {"local": "examples/data/sample", "remote": "inputs/sample"}
        resp, payload = request(server, "POST", "/api/upload", upload, POST)
        assert resp.status == 200, payload
        assert json.loads(payload)["files"] == 3
        for local in ("../outside", ".venv"):  # outside the project, or a hidden folder
            body = {"local": local, "remote": "x"}
            assert request(server, "POST", "/api/upload", body, POST)[0].status == 400

        job = {
            "input": "inputs/sample",
            "output": "outputs/wc",
            "job": JOB,
            "maps": 4,
            "reduces": 2,
        }
        resp, payload = request(server, "POST", "/api/submit", job, POST)
        assert resp.status == 200, payload
        job_id = json.loads(payload)["job_id"]
        status = cluster.client.wait(job_id, poll=0.1, timeout=60)
        assert status.state == mr_pb2.JOB_SUCCEEDED, status.error

        detail = json.loads(request(server, "GET", f"/api/job?id={job_id}")[1])
        assert detail["state"] == "JOB_SUCCEEDED"
        assert len(detail["attempts"]) >= 6  # 4 maps + 2 reduces
        overview = json.loads(request(server, "GET", "/api/cluster")[1])
        assert overview["reachable"]
        assert len(overview["workers"]) == 2
        assert [j["job_id"] for j in overview["jobs"]] == [job_id]
        entries = json.loads(request(server, "GET", "/api/ls?path=outputs/wc")[1])["entries"]
        assert any(e["path"].endswith("part-r-00000") for e in entries)

        text = json.loads(request(server, "GET", "/api/cat?path=outputs/wc")[1])["text"]
        wordcount = jobcode.load_job((JOBS / "wordcount.py").read_text(), "wordcount.py")
        expected = run_local(wordcount, REPO, ui.SAMPLE_DIR)
        assert sorted(text.splitlines(keepends=True)) == sorted(expected)

        resp, payload = request(server, "POST", "/api/submit", job, POST)  # output exists now
        assert resp.status == 409
        assert "already exists" in json.loads(payload)["error"]
    finally:
        stop(server)
        cluster.close()
        print(cluster.dump_logs())  # shown by pytest only if the test failed
