"""Move public MDBv3 data contracts out of the market-data facade."""

from __future__ import annotations

import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "rust" / "lo2cin4bt_core" / "src" / "market_data_kernel.rs"
TARGET = SOURCE.with_suffix("") / "contracts.rs"


def brace_delta(line: str, in_block: bool) -> tuple[int, bool]:
    delta = 0
    quote = False
    escaped = False
    index = 0
    while index < len(line):
        pair = line[index : index + 2]
        if in_block:
            if pair == "*/":
                in_block = False
                index += 2
                continue
            index += 1
            continue
        if quote:
            char = line[index]
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                quote = False
            index += 1
            continue
        if pair == "//":
            break
        if pair == "/*":
            in_block = True
            index += 2
            continue
        if line[index] == '"':
            quote = True
        elif line[index] == "{":
            delta += 1
        elif line[index] == "}":
            delta -= 1
        index += 1
    return delta, in_block


def item_end(lines: list[str], start: int) -> int:
    depth = 0
    opened = False
    in_block = False
    for index in range(start, len(lines)):
        delta, in_block = brace_delta(lines[index], in_block)
        opened = opened or delta > 0
        depth += delta
        if opened and depth == 0:
            return index + 1
    raise RuntimeError(f"unterminated item at {start + 1}")


def main() -> None:
    if TARGET.exists():
        raise RuntimeError("contracts module already exists")
    lines = SOURCE.read_text(encoding="utf-8").splitlines(keepends=True)
    public_type = re.compile(r"^pub\s+(?:struct|enum)\s+([A-Za-z0-9_]+)\b")
    items: list[tuple[int, int, str]] = []
    public_names: set[str] = set()
    for index, line in enumerate(lines):
        match = public_type.match(line)
        if not match:
            continue
        start = index
        while start > 0 and lines[start - 1].lstrip().startswith(("#[", "///")):
            start -= 1
        end = item_end(lines, index)
        items.append((start, end, "".join(lines[start:end]).strip()))
        public_names.add(match.group(1))

    for index, line in enumerate(lines):
        match = re.match(r"^impl\s+([A-Za-z0-9_]+)\s*\{", line)
        if not match or match.group(1) not in public_names:
            continue
        end = item_end(lines, index)
        text = "".join(lines[index:end]).strip()
        text = re.sub(r"(?m)^(\s*)fn\s+", r"\1pub(super) fn ", text)
        items.append((index, end, text))

    for start, end, _ in sorted(items, reverse=True):
        del lines[start:end]
    source = "".join(lines)
    anchor = "mod atomic_ingress;\n"
    if anchor not in source:
        raise RuntimeError("module anchor missing")
    source = source.replace(
        anchor, "mod contracts;\npub use contracts::*;\n" + anchor, 1
    )
    SOURCE.write_text(source, encoding="utf-8")
    TARGET.write_text(
        "use super::*;\n\n" + "\n\n".join(text for _, _, text in items) + "\n",
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()
