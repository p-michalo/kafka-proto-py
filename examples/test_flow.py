"""A test case built from the library steps: send a command with a trace context, wait for the result that
continues the trace, and keep the readable request/response of every step for the report."""

import json

from kafkaproto import MatchType, Registry, StepResult, steps, trace


def report(*results: StepResult) -> None:
    for r in results:
        print(f"\n### {r.label}: {r.code} ({r.elapsed_ms} ms) {r.message}\n{r.request}\n--- response ---\n{r.response}")


def test_command_is_answered_in_the_same_trace(kafka: Registry) -> None:
    t, s = trace.new_trace_id(), trace.new_span_id()
    consumer, producer = kafka.consumer(), kafka.producer()

    sent = steps.send_message(
        producer,
        "cmd",
        {"traceId": trace.uber(t, s), "name": "start"},
        key="order-1",
        headers=trace.trace_headers(t, s),
        label="1. send command",
    )
    # In a real system a service answers; here the test plays it (same trace, new span, our span as parent).
    producer.send("result", {"traceId": f"{t}:{trace.new_span_id()}:{s}:1", "name": "done"})
    answer = steps.wait_for_message(
        consumer, "result", MatchType.TRACE_ID, "", t, timeout=30, var="answer", label="2. wait for result"
    )
    last = steps.last_messages(consumer, "result", 3, label="3. last results")
    report(sent, answer, last)

    assert sent and answer and last
    assert json.loads(answer.variables["answer"])["message"]["name"] == "done"
    assert trace.parent_span_id_of(json.loads(answer.variables["answer_full"])["traceId"]) == s
