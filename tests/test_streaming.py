"""The stages must overlap, and inputs larger than the queues must not be lost."""

import threading

import pytest

from etl.core.pipeline import Pipeline, PipelineConfig
from etl.transformers.transformers import (
    DateParser, FieldDropper, FieldEnricher, FieldRenamer, RangeValidator, SchemaValidator,
)


def build(records, load, **config):
    defaults = dict(name="t", batch_size=10, queue_maxsize=2, timeout_seconds=10)
    return (Pipeline(PipelineConfig(**{**defaults, **config}))
            .add_extractor(records).add_transformer(lambda r: r).add_loader(load))


def test_input_larger_than_queues_is_complete():
    seen, lock = [], threading.Lock()

    def load(batch):
        with lock:
            seen.extend(r["id"] for r in batch)

    report = build(lambda: ({"id": i} for i in range(5_000)), load).run()
    assert sorted(seen) == list(range(5_000))
    assert report["status"] == "completed" and report["metrics"]["loaded"] == 5_000


def test_loading_starts_before_extraction_ends():
    loaded = threading.Event()

    def records():
        for i in range(10):
            yield {"id": i}
        assert loaded.wait(5), "nothing was loaded while extraction was still running"
        yield {"id": 10}

    report = build(records, lambda batch: loaded.set()).run()
    assert report["metrics"]["loaded"] == 11


def test_failed_extractor_does_not_hang():
    def records():
        raise OSError("source is down")
        yield

    with pytest.raises(RuntimeError, match="source is down"):
        build(records, lambda batch: None).run()


def test_cancel_stops_an_endless_source():
    def records():
        i = 0
        while True:
            yield {"id": i}
            i += 1

    pipeline = build(records, lambda batch: None)
    threading.Timer(0.3, pipeline.cancel).start()
    assert pipeline.run()["status"] == "cancelled"


def test_remaining_transformers():
    assert SchemaValidator({"id": int}, strict=True)({"id": 1, "x": 2}) is None
    assert SchemaValidator({"id": int})({"id": "1"}) is None
    assert RangeValidator("n", 0, 10)({"n": 11}) is None
    assert RangeValidator("n", 0, 10)({"n": "10"}) == {"n": "10"}
    assert DateParser(["d"])({"d": "25/12/2024"}) == {"d": "2024-12-25"}
    with pytest.raises(ValueError):
        DateParser(["d"])({"d": "soon"})
    assert FieldDropper(["a"])({"a": 1, "b": 2}) == {"b": 2}
    assert FieldRenamer({"a": "b"})({"a": 1}) == {"b": 1}
    assert FieldEnricher({"n2": lambda r: r["n"] * 2})({"n": 2}) == {"n": 2, "n2": 4}
