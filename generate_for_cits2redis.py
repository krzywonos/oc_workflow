from pathlib import Path

target_dir = Path(__file__).resolve().parent / "dir" / "temp" / "index_cnc" / "ocindex-data" / "data" / "rdf" / "2026" / "09"

PREDICATE = "<http://www.w3.org/ns/prov#atLocation>"
OBJECT = "<https://w3id.org/oc/index/index/>"

for ttl_path in target_dir.glob("*.ttl"):
    lines = ttl_path.read_text(encoding="utf-8").splitlines()
    out = []
    block = []

    def flush():
        if not block:
            return
        subject = block[0].split(" ", 1)[0]
        out.extend(block)
        out.append(f"{subject} {PREDICATE} {OBJECT} .")
        block.clear()

    for line in lines:
        if line.strip():
            block.append(line)
        else:
            flush()
            out.append(line)
    flush()

    ttl_path.write_text("\n".join(out) + "\n", encoding="utf-8")
    print(f"updated: {ttl_path.name} ({len(out)} lines)")