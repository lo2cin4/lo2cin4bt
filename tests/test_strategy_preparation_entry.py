from types import SimpleNamespace

import pytest

from autorunner import StrategyPreparation_autorunner as preparation


def test_author_and_run_preflight_the_same_loaded_request(monkeypatch):
    request = {
        "data_requirements": {
            "symbols": ["SPY"],
            "calendar": "CRYPTO_24_7",
            "bar_time": {"session_model": {"calendar_id": "XNYS"}},
        },
        "workflow": {"window": {"history_start": "2020-01-02"}},
    }
    loaded = SimpleNamespace(engine_request=request)
    calls = []

    class Loader:
        def load_config(self, path):
            calls.append(("load", path))
            return loaded

    class Validator:
        def validate_config(self, path):
            calls.append(("validate", path))
            return True

    def preflight(value):
        calls.append(("preflight", value))
        return "static-only"

    monkeypatch.setattr(preparation, "preflight_execution_capability", preflight)
    author_data, author_result = preparation.prepare_strategy_run("one.json", loader=Loader(), validator=Validator())
    run_result = preparation.preflight_loaded_strategy(author_data)
    assert author_data is loaded and author_result == run_result == "static-only"
    assert calls == [("validate", "one.json"), ("load", "one.json"), ("preflight", request), ("preflight", request)]
    assert calls[2][1] is calls[3][1] is request
    request["data_requirements"]["calendar"] = "BOGUS"
    with pytest.raises(ValueError, match="unsupported calendar id"):
        preparation.preflight_loaded_strategy(loaded)
    with pytest.raises(RuntimeError, match="did not compile"):
        preparation.preflight_loaded_strategy(SimpleNamespace(engine_request=None))
