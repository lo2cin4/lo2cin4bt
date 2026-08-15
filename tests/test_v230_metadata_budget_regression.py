from dataloader.market_data_loader_support import _V3_HANDOFF_METADATA_MAX_ROWS


def test_long_range_two_market_handoff_has_bounded_metadata_headroom() -> None:
    """Two long daily timelines must fit without conflating connector batch size."""

    # A 16-year execution timeline plus one reference timeline is already just
    # over 8k session descriptors. The aggregate handoff remains bounded, but
    # must not reuse the 8,192-row per-connector decode limit.
    assert _V3_HANDOFF_METADATA_MAX_ROWS >= 16_384
