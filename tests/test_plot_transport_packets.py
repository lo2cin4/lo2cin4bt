import copy

import pytest

from runtime_transport import rust_core_bridge as bridge


def _payload():
    return dict(run_id="run", chart_type="asset_curve_compare", title="Equity",
                x_axis="time", y_axis="equity", source_hashes=["a" * 64],
                artifact_source_refs=["canonical.json", "metrics.parquet"], generated_at="now",
                series=[dict(series_id="same", label="First", x=[str(i) for i in range(7)],
                             y=[100.0 + i for i in range(7)]),
                        dict(series_id="same", label="Second", reference_id="ref", x=["8", "9"], y=[-0.0, 3.5])])


def _project(payload):
    return dict(schema_version="plot_bundle.v1", contract_id="lo2cin4bt.plot_bundle.v1",
                **{key: copy.deepcopy(payload[key]) for key in ("run_id", "chart_type", "title", "source_hashes", "artifact_source_refs", "generated_at")},
                axes=dict(x=payload["x_axis"], y=payload["y_axis"]),
                legend=[item["label"] for item in payload["series"]],
                series=[dict(copy.deepcopy(item), annotations=[]) for item in payload["series"]])


def test_large_plot_is_bounded_without_changing_order_values_or_provenance(monkeypatch):
    monkeypatch.setattr(bridge, "PLOT_TRANSPORT_POINT_LIMIT", 3, raising=False)
    calls = []
    def project(operation, payload, *, timeout):
        assert operation == "plot_bundle" and timeout == 60
        calls.append(copy.deepcopy(payload))
        return _project(payload)
    monkeypatch.setattr(bridge, "_run_engine_service_operation", project)
    payload = _payload()
    original = copy.deepcopy(payload)
    actual = bridge.run_plot_bundle_via_cli(payload, timeout=60)
    assert actual == _project(original)
    assert payload == original
    assert all(sum(len(item["x"]) for item in call["series"]) <= 3 for call in calls)
    assert len(calls) > 1


@pytest.mark.parametrize("tamper", ["header", "values", "identity", "length"])
def test_large_plot_rejects_inconsistent_native_packet(monkeypatch, tamper):
    monkeypatch.setattr(bridge, "PLOT_TRANSPORT_POINT_LIMIT", 3, raising=False)
    count = 0
    def project(operation, payload, *, timeout):
        nonlocal count
        count += 1
        result = _project(payload)
        if count == 2:
            if tamper == "header":
                result["source_hashes"] = ["b" * 64]
            elif tamper == "values":
                result["series"][0]["y"][0] = 999.0
            elif tamper == "identity":
                result["series"][0]["label"] = "wrong"
            else:
                result["series"][0]["x"].pop()
        return result
    monkeypatch.setattr(bridge, "_run_engine_service_operation", project)
    with pytest.raises(ValueError, match="plot.*packet"):
        bridge.run_plot_bundle_via_cli(_payload(), timeout=60)


def test_actual_native_large_plot_retains_all_points():
    payload = _payload()
    count = bridge.PLOT_TRANSPORT_POINT_LIMIT + 7
    payload["series"][0]["x"] = [str(i) for i in range(count)]
    payload["series"][0]["y"] = [float(i) / 8 for i in range(count)]
    assert bridge.run_plot_bundle_via_cli(payload, timeout=60) == _project(payload)


def test_actual_native_rejects_invalid_value_in_late_packet():
    payload = _payload()
    count = bridge.PLOT_TRANSPORT_POINT_LIMIT + 1
    payload["series"][0]["x"] = [str(i) for i in range(count)]
    payload["series"][0]["y"] = [1.0] * count
    payload["series"][0]["y"][-1] = float("nan")
    with pytest.raises(ValueError, match="finite"):
        bridge.run_plot_bundle_via_cli(payload, timeout=60)
