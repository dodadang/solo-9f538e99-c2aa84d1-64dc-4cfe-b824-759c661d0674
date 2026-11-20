"""HTTP-level tests for the handoff export workflow."""

from __future__ import annotations

import json
import os
import sys

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.main import create_app  # noqa: E402


def tid(n: int) -> str:
    return f"{n:032x}"


def sid(n: int) -> str:
    return f"{n:016x}"


def span_dict(trace_id: str, n: int, service: str, **overrides) -> dict:
    item = {
        "traceId": trace_id,
        "spanId": sid(n),
        "name": f"POST /op-{n}",
        "kind": overrides.get("kind", 2),
        "startTimeUnixNano": str(1_700_000_000_000_000_000 + n),
        "endTimeUnixNano": str(1_700_000_000_500_000_000 + n),
        "attributes": [{"key": "http.route", "value": {"stringValue": "/secret"}}],
        "status": (
            {"code": 2, "message": "payment declined"}
            if overrides.get("error")
            else {"code": 1}
        ),
    }
    if overrides.get("parent"):
        item["parentSpanId"] = overrides["parent"]
    if "kind" in overrides:
        item["kind"] = overrides["kind"]
    return item


def payload(trace_id: str, items: list[dict]) -> dict:
    groups: dict[str, list[dict]] = {}
    for item in items:
        groups.setdefault(item.pop("_service"), []).append(item)
    return {
        "resourceSpans": [
            {
                "resource": {
                    "attributes": [
                        {"key": "service.name", "value": {"stringValue": service}}
                    ]
                },
                "scopeSpans": [{"scope": {"name": "test"}, "spans": spans}],
            }
            for service, spans in groups.items()
        ]
    }


class Clock:
    def __init__(self) -> None:
        self.now = 5000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture()
def clock():
    return Clock()


@pytest.fixture()
def client(tmp_path, clock):
    app = create_app(
        str(tmp_path / "traces.db"),
        handoff_dir=str(tmp_path / "handoffs"),
        start_sampler_thread=False,
        clock=clock,
    )
    with TestClient(app) as test_client:
        test_client.app_state = app.state
        yield test_client
    app.state.store.close()


def archive_trace(client, clock, trace_id: str) -> None:
    items = [
        {**span_dict(trace_id, 1, "gateway"), "_service": "gateway"},
        {
            **span_dict(trace_id, 2, "api", parent=sid(1)),
            "_service": "api",
        },
        {
            **span_dict(trace_id, 3, "payments", parent=sid(2), error=True),
            "_service": "payments",
        },
    ]
    response = client.post(
        "/v1/traces",
        content=json.dumps(payload(trace_id, items)),
        headers={"content-type": "application/json"},
    )
    assert response.status_code == 200
    clock.advance(2.1)
    client.app_state.sampler.tick()
    assert client.app_state.store.count() == 1


def test_detail_page_offers_service_selection(client, clock):
    trace_id = tid(1)
    archive_trace(client, clock, trace_id)
    page = client.get(f"/traces/{trace_id}")
    assert page.status_code == 200
    for service in ("gateway", "api", "payments"):
        assert f'value="{service}"' in page.text
    assert "Generate handoff file" in page.text
    assert "Generated handoff files (0)" in page.text


def test_generate_download_and_roundtrip_to_v1_traces(client, clock):
    trace_id = tid(2)
    archive_trace(client, clock, trace_id)

    response = client.post(
        f"/traces/{trace_id}/handoffs",
        data={"services": ["api", "payments"]},
        follow_redirects=False,
    )
    assert response.status_code == 303
    location = response.headers["location"]
    handoff_id = location.split("handoff=")[1]

    page = client.get(location)
    assert "Handoff file ready" in page.text
    assert "Generated handoff files (1)" in page.text
    # Parent/child relations are rendered with the fresh span ids.
    assert "tree-row" in page.text and "root" in page.text

    download = client.get(f"/handoffs/{handoff_id}/download")
    assert download.status_code == 200
    assert download.headers["content-type"] == "application/json"
    assert "attachment" in download.headers["content-disposition"]
    assert handoff_id in download.headers["content-disposition"]

    document = download.json()
    spans = [
        span
        for group in document["resourceSpans"]
        for span in group["scopeSpans"][0]["spans"]
    ]
    assert len(spans) == 2
    services = {
        group["resource"]["attributes"][0]["value"]["stringValue"]
        for group in document["resourceSpans"]
    }
    assert services == {"api", "payments"}
    fresh_trace = {span["traceId"] for span in spans}
    assert len(fresh_trace) == 1 and trace_id not in fresh_trace
    # All names are placeholders; ids are fresh; timestamps are original ns.
    assert all(span["name"] == "span" for span in spans)
    assert all(span["spanId"] not in {sid(1), sid(2), sid(3)} for span in spans)
    assert all(span["startTimeUnixNano"].startswith("1700000000") for span in spans)
    raw = download.text
    for forbidden in ("/secret", "payment declined", "events", "links", "POST /op"):
        assert forbidden not in raw

    # The document is itself a valid /v1/traces request body.
    replayed = client.post(
        "/v1/traces",
        content=download.content,
        headers={"content-type": "application/json"},
    )
    assert replayed.status_code == 200
    assert replayed.json() == {}

    # Downloading again returns identical bytes.
    assert client.get(f"/handoffs/{handoff_id}/download").content == download.content


def test_reparenting_when_intermediate_service_is_deselected(client, clock):
    trace_id = tid(3)
    archive_trace(client, clock, trace_id)
    response = client.post(
        f"/traces/{trace_id}/handoffs",
        data={"services": "payments"},
        follow_redirects=False,
    )
    handoff_id = response.headers["location"].split("handoff=")[1]
    document = client.get(f"/handoffs/{handoff_id}/download").json()
    span = document["resourceSpans"][0]["scopeSpans"][0]["spans"][0]
    # gateway and api ancestors were dropped: the payment span is a root.
    assert "parentSpanId" not in span
    assert document["resourceSpans"][0]["resource"]["attributes"][0]["value"][
        "stringValue"
    ] == "payments"


def test_empty_selection_is_refused_with_page_message(client, clock):
    trace_id = tid(4)
    archive_trace(client, clock, trace_id)
    response = client.post(f"/traces/{trace_id}/handoffs", data={})
    assert response.status_code == 400
    assert "Handoff not generated" in response.text
    assert "at least one service" in response.text
    assert "Generated handoff files (0)" in response.text


def test_unknown_trace_returns_missing_page(client):
    response = client.post(f"/traces/{tid(999)}/handoffs", data={"services": "x"})
    assert response.status_code == 404
    assert "not archived" in response.text
    assert client.get("/handoffs/" + "ab" * 16 + "/download").status_code == 404


def test_cyclic_parent_chain_blocks_download(client, clock):
    """A cycle injected straight into the archive must refuse generation."""

    trace_id = tid(5)
    archive_trace(client, clock, trace_id)
    store = client.app_state.store
    with store._lock:
        store._conn.execute(
            "UPDATE archived_spans SET parent_span_id = ? WHERE trace_id = ? AND span_id = ?",
            (sid(1), trace_id, sid(1)),
        )
        store._conn.commit()

    response = client.post(
        f"/traces/{trace_id}/handoffs",
        data={"services": "gateway"},
        follow_redirects=False,
    )
    assert response.status_code == 400
    assert "cycle" in response.text
    assert "Generated handoff files (0)" in response.text
    assert os.listdir(store.handoff_dir) == []


def test_save_failure_is_explained_without_a_download(client, clock, monkeypatch):
    trace_id = tid(7)
    archive_trace(client, clock, trace_id)
    store = client.app_state.store

    def fail_save(*_args, **_kwargs):
        from app.handoff import HandoffError

        raise HandoffError("could not save handoff file: read-only filesystem")

    monkeypatch.setattr(store, "save_handoff", fail_save)
    response = client.post(
        f"/traces/{trace_id}/handoffs",
        data={"services": "payments"},
        follow_redirects=False,
    )
    assert response.status_code == 400
    assert "Handoff not generated" in response.text
    assert "read-only filesystem" in response.text
    # Nothing was recorded, so no download is offered.
    assert store.list_handoffs(trace_id) == []
    assert "Generated handoff files (0)" in response.text


def test_replaced_trace_keeps_old_download_byte_identical(client, clock):
    trace_id = tid(6)
    archive_trace(client, clock, trace_id)
    first = client.post(
        f"/traces/{trace_id}/handoffs",
        data={"services": "payments"},
        follow_redirects=False,
    )
    first_id = first.headers["location"].split("handoff=")[1]
    first_bytes = client.get(f"/handoffs/{first_id}/download").content

    # Same trace id is archived again after the closed-id retention horizon,
    # so the sampler admits it and ArchiveStore replaces the archive (v2).
    clock.advance(301)
    items = [
        {
            **span_dict(trace_id, 7, "payments", error=True),
            "_service": "payments",
        }
    ]
    client.post(
        "/v1/traces",
        content=json.dumps(payload(trace_id, items)),
        headers={"content-type": "application/json"},
    )
    clock.advance(2.1)
    client.app_state.sampler.tick()

    detail = client.get(f"/traces/{trace_id}")
    assert "archive v2" in detail.text
    # The old handoff still delivers the exact same bytes and is still listed.
    assert client.get(f"/handoffs/{first_id}/download").content == first_bytes
    assert first_id in detail.text

    # A new export is generated against version 2 and is a different document.
    second = client.post(
        f"/traces/{trace_id}/handoffs",
        data={"services": "payments"},
        follow_redirects=False,
    )
    second_id = second.headers["location"].split("handoff=")[1]
    second_bytes = client.get(f"/handoffs/{second_id}/download").content
    assert second_id != first_id and second_bytes != first_bytes
    assert client.get(f"/handoffs/{first_id}/download").content == first_bytes


def test_handoff_survives_app_restart_with_same_volume(tmp_path, clock):
    db_path = str(tmp_path / "traces.db")
    handoff_dir = str(tmp_path / "handoffs")
    app = create_app(
        db_path, handoff_dir=handoff_dir, start_sampler_thread=False, clock=clock
    )
    with TestClient(app) as first_client:
        first_client.app_state = app.state
        trace_id = tid(8)
        archive_trace(first_client, clock, trace_id)
        response = first_client.post(
            f"/traces/{trace_id}/handoffs",
            data={"services": "api"},
            follow_redirects=False,
        )
        handoff_id = response.headers["location"].split("handoff=")[1]
        original = first_client.get(f"/handoffs/{handoff_id}/download").content
    app.state.store.close()

    # Simulate a service restart: a brand new app over the same SQLite volume.
    restarted_app = create_app(
        db_path, handoff_dir=handoff_dir, start_sampler_thread=False, clock=clock
    )
    with TestClient(restarted_app) as second_client:
        response = second_client.get(f"/handoffs/{handoff_id}/download")
        assert response.status_code == 200
        assert response.content == original
    restarted_app.state.store.close()
