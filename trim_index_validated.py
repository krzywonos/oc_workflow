from pathlib import Path

target_dir = Path(__file__).resolve().parent / "dir" / "temp" / "index-validated"

OLD_HEADER = "citing_id,cited_id"
NEW_HEADER = "citing,cited"

for csv_path in target_dir.glob("*.csv"):
    lines = csv_path.read_text(encoding="utf-8").splitlines(keepends=True)
    if not lines:
        print(f"skipped (empty): {csv_path.name}")
        continue

    first = lines[0]
    stripped = first.rstrip("\r\n")
    if stripped != OLD_HEADER:
        print(f"skipped (unexpected header '{stripped}'): {csv_path.name}")
        continue

    ending = first[len(stripped):]          # preserve original line ending
    lines[0] = NEW_HEADER + ending
    csv_path.write_text("".join(lines), encoding="utf-8")
    print(f"updated: {csv_path.name}")