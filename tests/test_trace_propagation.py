"""T-173: the trace survives this component. A request that arrives with a W3C `traceparent` is a
span in the caller's trace, the calls it makes to other services carry that same trace on, and so
do the events it puts on Kafka and the orders it takes off. These fail if telemetry.setup stops
instrumenting FastAPI or httpx, or an event loses its traceparent header."""

from __future__ import annotations

import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from integration import telemetry

Downstream = tuple[str, list[dict[str, str]]]
TRACE, PARENT = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
CALLER = f"00-{TRACE}-{PARENT}-01"
SPANS = InMemorySpanExporter()
telemetry.setup("trace-test", exporter=SPANS)


@pytest.fixture
def downstream() -> Iterator[Downstream]:
    """Another service, on localhost: what each call to it carried."""
    seen: list[dict[str, str]] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            seen.append({k.lower(): v for k, v in self.headers.items()})
            self.send_response(204)
            self.end_headers()

        def log_message(self, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}/api", seen
    server.shutdown()


def _app(url: str) -> FastAPI:
    app = FastAPI()

    @app.get("/work")
    def work() -> dict[str, str]:
        httpx.get(url, timeout=5)
        return {"ok": "yes"}

    telemetry.setup("trace-test", app=app)
    return app


def test_a_request_joins_the_callers_trace_and_carries_it_to_what_it_calls(downstream: Downstream) -> None:
    url, seen = downstream
    SPANS.clear()
    with TestClient(_app(url)) as client:
        r = client.get("/work", headers={"traceparent": CALLER})
    assert r.status_code == 200
    server = [s for s in SPANS.get_finished_spans() if s.kind.name == "SERVER"]
    assert server and all(f"{s.context.trace_id:032x}" == TRACE for s in server)
    assert server[0].parent is not None and f"{server[0].parent.span_id:016x}" == PARENT
    [call] = seen
    _, trace_id, span_id, flags = call["traceparent"].split("-")
    assert trace_id == TRACE and span_id != PARENT and flags == "01"


def test_without_a_traceparent_the_request_starts_a_trace_of_its_own(downstream: Downstream) -> None:
    url, seen = downstream
    with TestClient(_app(url)) as client:
        client.get("/work")
    [call] = seen
    assert call["traceparent"].split("-")[1] not in (TRACE, "0" * 32)


# --- Through Kafka: a delivery's event is published in the trace the delivery arrived in, and an
# order consumed is sent to the vendor in its producer's trace.


def test_a_deliverys_event_goes_to_kafka_in_the_trace_it_arrived_in(
    cfg: Any, secrets: Any, store: Any, contracts: Any, auditor: Any
) -> None:
    from opentelemetry import trace
    from opentelemetry.propagate import extract

    from integration.relay import Relay
    from integration.webhooks import Receiver

    from .fakes import Producer
    from .test_webhooks import NOW, body, headers

    receiver = Receiver(cfg, secrets, store, contracts, auditor, source="emr/test", clock=lambda: NOW)
    raw = body()
    with trace.get_tracer("test").start_as_current_span("webhook", context=extract({"traceparent": CALLER})):
        assert receiver.receive(cfg.webhooks[0], headers(raw), raw).status == 202
    producer = Producer()
    Relay(store, contracts, producer).step()
    [sent] = producer.sent
    assert sent["headers"]["traceparent"].decode().split("-")[1] == TRACE
    assert sent["headers"]["valxel-dataset"] == b"lab-result"  # the event's own headers stay


def test_an_order_is_sent_to_the_vendor_in_its_producers_trace(
    store: Any, contracts: Any, auditor: Any
) -> None:
    from opentelemetry import trace

    from .fakes import Msg
    from .test_flow import order, outbound

    seen: list[str] = []

    class Vendor:
        def post(self, path: str, *, idempotency_key: str, json: Any) -> None:
            seen.append(f"{trace.get_current_span().get_span_context().trace_id:032x}")

    msg = Msg("emr.lab-order.v1", order(), headers=[("traceparent", CALLER.encode())])
    out, consumer, _ = outbound(store, contracts, auditor, Vendor(), msg)
    out.step()
    assert seen == [TRACE] and consumer.committed == [0]
