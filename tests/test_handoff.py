"""Unit tests for handoff document generation and persistence."""

from __future__ import annotations

import json
import os
import sqlite3
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.handoff import HANDOFF_SPAN_NAME, HandoffError, build_handoff  # noqa: E402
from app.models import SpanRecord  # noqa: E402
from app.storage import ArchiveStore  # noqa: E402

HEX32 = "0123456789abcdef0123456789abcdef"


def span(
    sid: str,
    service: str,
    *,
    parent: str | None = None,
    kind: str = "SERVER",
    status: str = "UNSET",
    seq: int = 0,
    start: int = 1_700_000_000_000_000_000,
    end: int = 1_700_000_000_500_000_000,
) -> dict:
    return {
        "trace_id": HEX32,
        "span_id": sid,
        "parent_span_id": parent,
        "name": f"real operation {sid}",
        "kind": kind,
        "status_code": status,
        "status_message": "do not export me",
        "service_name": service,
        "start_time_ns": start,
        "end_time_ns": end,
        "duration_ns": end - start,
        "event_count": 2,
        "link_count": 1,
        "seq": seq,
    }


def trace(spans: list[dict]) -> dict:
    return {
        "trace_id": HEX32,
        "archive_version": 1,
        "span_count": len(spans),
        "spans": sorted(spans, key=lambda item: (item["seq"], item["span_id"])),
    }


def all_spans(doc: dict) -> list[dict]:
    return [
        item
        for group in doc["resourceSpans"]
        for item in group["scopeSpans"][0]["spans"]
    ]


# --------------------------------------------------------------------- builder
def test_document_is_valid_otlp_json_with_only_allowed_fields():
    source = trace(
        [
            span("1111111111111111", "api", seq=0, status="OK"),
            span(
                "2222222222222222",
                "payments",
                parent="1111111111111111",
                seq=1,
                kind="CLIENT",
                status="ERROR",
            ),
        ]
    )
    built = build_handoff(source, ["api", "payments"])
    doc = json.loads(built.content)

    assert set(doc) == {"resourceSpans"}
    groups = doc["resourceSpans"]
    # One resource group per selected service, sorted by name.
    services = [
        group["resource"]["attributes"][0]["value"]["stringValue"]
        for group in groups
    ]
    assert services == ["api", "payments"]
    for group in groups:
        # Only service.name survives on the resource.
        assert group["resource"]["attributes"] == [
            {"key": "service.name", "value": {"stringValue": group["resource"]["attributes"][0]["value"]["stringValue"]}}
        ]

    exported = {item["spanId"]: item for item in all_spans(doc)}
    assert len(exported) == 2
    for item in exported.values():
        assert item["name"] == HANDOFF_SPAN_NAME
        assert set(item) <= {
            "traceId",
            "spanId",
            "parentSpanId",
            "name",
            "kind",
            "startTimeUnixNano",
            "endTimeUnixNano",
            "status",
        }
        # No attributes, events, links or status message anywhere in the bytes.
    raw = built.content.decode("utf-8")
    # No span-level attributes, events, links or status message anywhere.
    for forbidden in ("\"events\"", "\"links\"", "\"message\"", "real operation", "do not export"):
        assert forbidden not in raw
    # The only attribute key left in the whole document is service.name.
    assert "\"key\": \"service.name\"" in raw
    assert raw.count("\"key\":") == 2  # one per resource group
    # Status carries only the numeric code; ERROR maps to 2.
    child = next(item for item in all_spans(doc) if item["kind"] == 3)
    assert child["status"] == {"code": 2}


def test_fresh_trace_and_span_ids_per_file_distinct_from_originals():
    source = trace(
        [
            span("1111111111111111", "api", seq=0),
            span("2222222222222222", "api", parent="1111111111111111", seq=1),
        ]
    )
    first = build_handoff(source, ["api"])
    second = build_handoff(source, ["api"])

    assert first.content != second.content  # fresh ids every time
    for built in (first, second):
        doc = json.loads(built.content)
        trace_id = doc["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["traceId"]
        assert len(trace_id) == 32 and trace_id != HEX32 and trace_id != "0" * 32
        ids = [item["spanId"] for item in all_spans(doc)]
        assert len(ids) == 2 and len(set(ids)) == 2
        for sid in ids:
            assert len(sid) == 16 and sid != "0" * 16
            assert sid not in {"1111111111111111", "2222222222222222"}
        assert {item["traceId"] for item in all_spans(doc)} == {trace_id}


def test_original_nanosecond_timestamps_are_preserved_as_strings():
    source = trace([span("1111111111111111", "api", start=123, end=456)])
    item = all_spans(json.loads(build_handoff(source, ["api"]).content))[0]
    assert item["startTimeUnixNano"] == "123"
    assert item["endTimeUnixNano"] == "456"


def test_only_selected_services_are_kept():
    source = trace(
        [
            span("1111111111111111", "api", seq=0),
            span("2222222222222222", "billing", seq=1),
            span("3333333333333333", "payments", seq=2),
        ]
    )
    doc = json.loads(build_handoff(source, ["billing"]).content)
    services = {
        group["resource"]["attributes"][0]["value"]["stringValue"]
        for group in doc["resourceSpans"]
    }
    assert services == {"billing"}
    assert len(all_spans(doc)) == 1


def test_reparent_to_nearest_retained_ancestor_else_root():
    source = trace(
        [
            span("1111111111111111", "gateway", seq=0),
            span("2222222222222222", "gateway", parent="1111111111111111", seq=1),
            span("3333333333333333", "billing", parent="2222222222222222", seq=2),
            span("4444444444444444", "other", parent="3333333333333333", seq=3),
        ]
    )
    # billing alone: gateway intermediary and "other" subtree both dropped,
    # so the surviving span is promoted to root.
    only_billing = json.loads(build_handoff(source, ["billing"]).content)
    billing_span = all_spans(only_billing)[0]
    assert "parentSpanId" not in billing_span

    # gateway + billing: billing re-parents onto its nearest retained ancestor,
    # which is the second gateway span (the first gateway span is the root).
    both = json.loads(
        build_handoff(source, ["gateway", "billing"]).content
    )
    groups = {
        group["resource"]["attributes"][0]["value"]["stringValue"]: group[
            "scopeSpans"
        ][0]["spans"]
        for group in both["resourceSpans"]
    }
    gateway_spans = groups["gateway"]
    gateway_root = next(item for item in gateway_spans if "parentSpanId" not in item)
    gateway_child = next(item for item in gateway_spans if "parentSpanId" in item)
    assert gateway_child["parentSpanId"] == gateway_root["spanId"]
    billing_span = groups["billing"][0]
    assert billing_span["parentSpanId"] == gateway_child["spanId"]


def test_parent_chain_cycle_is_refused():
    source = trace(
        [
            span("1111111111111111", "api", parent="2222222222222222", seq=0),
            span("2222222222222222", "api", parent="1111111111111111", seq=1),
        ]
    )
    with pytest.raises(HandoffError, match="cycle"):
        build_handoff(source, ["api"])

    # A self-loop is a cycle too.
    self_loop = trace([span("1111111111111111", "api", parent="1111111111111111")])
    with pytest.raises(HandoffError, match="cycle"):
        build_handoff(self_loop, ["api"])


def test_cycle_reached_through_ancestors_is_refused():
    # The cyclic pair belongs to a different service, but the retained span's
    # own ancestor chain still walks into that cycle.
    source = trace(
        [
            span("1111111111111111", "api", parent="2222222222222222", seq=0),
            span("2222222222222222", "api", parent="1111111111111111", seq=1),
            span("3333333333333333", "billing", parent="1111111111111111", seq=2),
        ]
    )
    with pytest.raises(HandoffError, match="cycle"):
        build_handoff(source, ["billing"])


def test_illegal_kind_and_status_are_omitted_but_span_kept():
    source = trace(
        [
            span("1111111111111111", "api", kind="UNKNOWN(9)", status="WEIRD", seq=0),
            span("2222222222222222", "api", kind="UNSPECIFIED", status="UNSET", seq=1),
        ]
    )
    items = all_spans(json.loads(build_handoff(source, ["api"]).content))
    assert len(items) == 2
    weird = next(item for item in items if "kind" not in item)
    assert "status" not in weird
    unset = next(item for item in items if item.get("kind") == 0)
    assert unset["status"] == {"code": 0}


def test_empty_or_unknown_selection_is_rejected():
    source = trace([span("1111111111111111", "api")])
    with pytest.raises(HandoffError, match="at least one"):
        build_handoff(source, [])
    with pytest.raises(HandoffError, match="unknown service"):
        build_handoff(source, ["ghost"])


def test_tree_metadata_matches_document_parentage():
    source = trace(
        [
            span("1111111111111111", "api", seq=0),
            span("2222222222222222", "api", parent="1111111111111111", seq=1),
            span("3333333333333333", "billing", seq=2),
        ]
    )
    built = build_handoff(source, ["api", "billing"])
    tree = built.tree()
    assert len(tree["nodes"]) == 3
    assert len(tree["roots"]) == 2
    doc = json.loads(built.content)
    doc_parents = {
        item["spanId"]: item.get("parentSpanId") for item in all_spans(doc)
    }
    for node in tree["nodes"]:
        assert doc_parents[node["spanId"]] == node["parentSpanId"]
        assert node["root"] is (node["parentSpanId"] is None)


# ------------------------------------------------------------------ persistence
@pytest.fixture()
def store(tmp_path):
    store = ArchiveStore(str(tmp_path / "traces.db"))
    yield store
    store.close()


def _seed_trace(store: ArchiveStore, trace_id: str = HEX32) -> dict:
    records = [
        SpanRecord(
            trace_id=trace_id,
            span_id="1111111111111111",
            parent_span_id=None,
            name="root",
            kind="SERVER",
            status_code="ERROR",
            status_message="boom",
            is_error=True,
            start_time_ns="1700000000000000000",
            end_time_ns="1700000000500000000",
            duration_ns=500_000_000,
            service_name="api",
            event_count=0,
            link_count=0,
            resource_json="{}",
            scope_json="{}",
            attributes_json="{}",
            raw_json="{}",
            seq=0,
        ),
        SpanRecord(
            trace_id=trace_id,
            span_id="2222222222222222",
            parent_span_id="1111111111111111",
            name="child",
            kind="CLIENT",
            status_code="OK",
            status_message="",
            is_error=False,
            start_time_ns="1700000000100000000",
            end_time_ns="1700000000400000000",
            duration_ns=300_000_000,
            service_name="payments",
            event_count=0,
            link_count=0,
            resource_json="{}",
            scope_json="{}",
            attributes_json="{}",
            raw_json="{}",
            seq=1,
        ),
    ]
    store.write_trace(trace_id, records)
    return store.get_trace(trace_id)


def test_save_and_read_roundtrip_with_integrity_check(store, tmp_path):
    archived = _seed_trace(store)
    built = build_handoff(archived, ["api", "payments"])
    record = store.save_handoff(HEX32, archived["archive_version"], built)

    assert record["trace_id"] == HEX32
    assert record["archive_version"] == 1
    assert record["service_names"] == ["api", "payments"]
    assert record["span_count"] == 2 and record["root_count"] == 1
    assert os.path.isfile(os.path.join(store.handoff_dir, record["filename"]))

    loaded, content = store.read_handoff_bytes(record["handoff_id"])
    assert content == built.content
    assert loaded["content_sha256"] == built.content_sha256
    assert store.list_handoffs(HEX32) == [record]


def test_download_bytes_immutable_after_trace_is_replaced(store):
    archived = _seed_trace(store)
    built = build_handoff(archived, ["api"])
    record = store.save_handoff(HEX32, archived["archive_version"], built)
    _, before = store.read_handoff_bytes(record["handoff_id"])

    # Same trace id archived again: version bumps, old download stays put.
    replaced = _seed_trace(store)
    assert replaced["archive_version"] == 2
    assert store.get_trace(HEX32)["archive_version"] == 2
    _, after = store.read_handoff_bytes(record["handoff_id"])
    assert after == before

    second = build_handoff(replaced, ["api"])
    record2 = store.save_handoff(HEX32, replaced["archive_version"], second)
    assert record2["archive_version"] == 2
    assert record2["handoff_id"] != record["handoff_id"]
    listing = store.list_handoffs(HEX32)
    assert [item["handoff_id"] for item in listing] == [
        record2["handoff_id"],
        record["handoff_id"],
    ]
    # Both files still deliver their own bytes.
    assert store.read_handoff_bytes(record["handoff_id"])[1] == before
    assert store.read_handoff_bytes(record2["handoff_id"])[1] == second.content


def test_save_failure_leaves_no_dangling_record(store, monkeypatch):
    archived = _seed_trace(store)
    built = build_handoff(archived, ["api"])

    def fail_replace(_src, _dst):
        raise OSError("disk on fire")

    monkeypatch.setattr("app.storage.os.replace", fail_replace)
    with pytest.raises(HandoffError, match="could not save"):
        store.save_handoff(HEX32, 1, built)
    assert store.list_handoffs(HEX32) == []
    # The temp file is cleaned up as well.
    leftovers = [name for name in os.listdir(store.handoff_dir) if name.startswith(".")]
    assert leftovers == []


def test_missing_and_corrupted_download_are_rejected(store):
    archived = _seed_trace(store)
    record = store.save_handoff(HEX32, 1, build_handoff(archived, ["api"]))
    with pytest.raises(HandoffError):
        store.read_handoff_bytes("deadbeef" * 4)

    path = os.path.join(store.handoff_dir, record["filename"])
    with open(path, "wb") as handle:
        handle.write(b"tampered")
    with pytest.raises(HandoffError, match="integrity"):
        store.read_handoff_bytes(record["handoff_id"])


def test_legacy_sqlite_volume_is_migrated_and_can_export(tmp_path):
    db_path = str(tmp_path / "legacy.db")
    # Create the schema exactly as the pre-handoff release wrote it.
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE archived_traces (
            trace_id TEXT PRIMARY KEY, first_seen_ns INTEGER NOT NULL,
            last_span_ns INTEGER NOT NULL, archived_at_ns INTEGER NOT NULL,
            span_count INTEGER NOT NULL, error_count INTEGER NOT NULL,
            root_name TEXT, root_span_id TEXT, service_names TEXT NOT NULL DEFAULT '[]',
            min_start_ns INTEGER, max_end_ns INTEGER, duration_ns INTEGER
        );
        CREATE TABLE archived_spans (
            trace_id TEXT NOT NULL, span_id TEXT NOT NULL, seq INTEGER NOT NULL,
            parent_span_id TEXT, name TEXT NOT NULL DEFAULT '',
            kind TEXT NOT NULL DEFAULT 'UNSPECIFIED',
            status_code TEXT NOT NULL DEFAULT 'UNSET',
            status_message TEXT NOT NULL DEFAULT '', service_name TEXT,
            start_time_ns INTEGER, end_time_ns INTEGER, duration_ns INTEGER,
            event_count INTEGER NOT NULL DEFAULT 0, link_count INTEGER NOT NULL DEFAULT 0,
            attributes_json TEXT NOT NULL DEFAULT '{}',
            resource_json TEXT NOT NULL DEFAULT '{}',
            scope_json TEXT NOT NULL DEFAULT '{}', raw_json TEXT NOT NULL DEFAULT '{}',
            PRIMARY KEY (trace_id, span_id)
        );
        """
    )
    conn.execute(
        "INSERT INTO archived_traces VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            HEX32, 1, 1, 1, 1, 0, "root", "1111111111111111",
            json.dumps(["api"]), 1, 2, 1,
        ),
    )
    conn.execute(
        "INSERT INTO archived_spans VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            HEX32, "1111111111111111", 0, None, "root", "SERVER", "UNSET", "",
            "api", 1, 2, 1, 0, 0, "{}", "{}", "{}", "{}",
        ),
    )
    conn.commit()
    conn.close()

    migrated = ArchiveStore(db_path)
    try:
        archived = migrated.get_trace(HEX32)
        assert archived["archive_version"] == 1
        built = build_handoff(archived, ["api"])
        record = migrated.save_handoff(HEX32, 1, built)
        _, content = migrated.read_handoff_bytes(record["handoff_id"])
        assert json.loads(content)["resourceSpans"][0]["resource"]["attributes"][0][
            "value"
        ]["stringValue"] == "api"
    finally:
        migrated.close()
