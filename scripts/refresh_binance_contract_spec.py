"""Capture or verify the public Binance USD-M perpetual contract archive."""
from argparse import ArgumentParser
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import re
from urllib.request import urlopen

OFFICIAL_URLS = (
    "https://www.binance.com/fapi/v1/exchangeInfo",
    "https://fapi.binance.com/fapi/v1/exchangeInfo",
)
SCHEMA = "binance_archived_contract_spec.v1"
MAX_BYTES = 4 * 1024 * 1024


def increment(value):
    if not isinstance(value, str) or re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", value) is None or Decimal(value) <= 0:
        raise ValueError(f"Expected positive decimal exchange increment: {value!r}")
    return value


def project(raw):
    if not isinstance(raw.get("symbols"), list):
        raise ValueError("Official response has no symbols list")
    contracts = []
    for entry in raw["symbols"]:
        if (entry["status"], entry["contractType"], entry["quoteAsset"], entry["marginAsset"]) != (
            "TRADING", "PERPETUAL", "USDT", "USDT",
        ):
            continue
        contract = {key: entry[key] for key in ("symbol", "contractType", "quoteAsset", "marginAsset")}
        for target, filter_type in (("tickSize", "PRICE_FILTER"), ("stepSize", "LOT_SIZE")):
            value, = [row[target] for row in entry["filters"] if row["filterType"] == filter_type]
            contract[target] = increment(value)
        contracts.append(contract)
    contracts.sort(key=lambda row: row["symbol"])
    validate(contracts)
    return contracts


def validate(contracts):
    symbols = [row["symbol"] for row in contracts]
    if symbols != sorted(set(symbols)) or not {"BTCUSDT", "ETHUSDT", "SOLUSDT"} <= set(symbols):
        raise ValueError("Invalid, duplicate, or incomplete exchange symbol universe")
    for row in contracts:
        if (row["contractType"], row["quoteAsset"], row["marginAsset"]) != ("PERPETUAL", "USDT", "USDT"):
            raise ValueError("Only USDT perpetual contracts are supported")
        if not row["symbol"].endswith("USDT") or not row["symbol"].isalnum() or row["symbol"] != row["symbol"].upper():
            raise ValueError(f"Invalid exchange symbol: {row['symbol']!r}")
        increment(row["tickSize"])
        increment(row["stepSize"])


def render(raw_bytes, source_url, captured_at):
    return (json.dumps({
        "schema_version": SCHEMA, "source_url": source_url, "captured_at": captured_at,
        "contracts": project(json.loads(raw_bytes)),
    }, indent=2, ensure_ascii=False) + "\n").encode("utf-8")


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--source-url", choices=OFFICIAL_URLS, default=OFFICIAL_URLS[0])
    parser.add_argument("--raw", type=Path, help="Replay a retained official response")
    parser.add_argument("--captured-at", help="UTC retrieval timestamp when replaying --raw")
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--expected-sha256")
    args = parser.parse_args()
    if args.verify:
        data = args.archive.read_bytes()
        payload = json.loads(data)
        if payload["schema_version"] != SCHEMA or payload["source_url"] not in OFFICIAL_URLS:
            raise ValueError("Unexpected archive schema or provenance")
        validate(payload["contracts"])
        if args.raw and render(args.raw.read_bytes(), payload["source_url"], payload["captured_at"]) != data:
            raise ValueError("Retained raw response does not reproduce the archive byte-for-byte")
    else:
        if args.raw:
            if not args.captured_at:
                parser.error("--raw requires the original --captured-at")
            raw_bytes = args.raw.read_bytes()
            captured = args.captured_at
        else:
            with urlopen(args.source_url, timeout=30) as response:
                if response.geturl() != args.source_url or response.status != 200:
                    raise ValueError("Official response identity changed")
                raw_bytes = response.read(MAX_BYTES + 1)
            if len(raw_bytes) > MAX_BYTES:
                raise ValueError("Exchange response exceeds archive limit")
            captured = datetime.now(timezone.utc).isoformat()
        data = render(raw_bytes, args.source_url, captured)
        payload = json.loads(data)
    digest = sha256(data).hexdigest()
    if args.expected_sha256 and digest != args.expected_sha256:
        raise ValueError(f"Archive SHA-256 differs: {digest}")
    if not args.verify:
        with args.archive.open("xb") as output:
            output.write(data)
    print(json.dumps({
        "source_url": payload["source_url"], "captured_at": payload["captured_at"],
        "contract_count": len(payload["contracts"]), "sha256": digest,
    }))


if __name__ == "__main__":
    main()
