import csv
from pathlib import Path

INPUT_DIR = Path("dir/temp/meta-validated")
OUTPUT_DIR = Path("dir/output/meta/ocmetacsv_output")

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# --- config ---
PUBLISHER_MODE = "replace"  # "append" or "replace"

# --- counters ---
br_counter = 1
ra_counter = 1
rp_counter = 1
file_counter = 0;


def format_br_id(counter):
    return f"omid:br/060{counter}"


def format_ra_id(counter):
    return f"omid:ra/060{counter}"


def format_rp_id(counter):
    return f"omid:ra/060{counter}"  # same prefix as authors per your spec


def process_author(author_str):
    global ra_counter

    authors = [a.strip() for a in author_str.split(";") if a.strip()]
    result = []

    for author in authors:
        omid = format_ra_id(ra_counter)
        ra_counter += 1

        if "[" in author and "]" in author:
            name, ids = author.split("[", 1)
            ids = ids.rstrip("]")
            new_ids = f"{omid} {ids}"
            result.append(f"{name.strip()} [{new_ids}]")
        else:
            result.append(f"{author} [{omid}]")

    return "; ".join(result)


def process_publisher(pub_str):
    global ra_counter

    if not pub_str.strip():
        return pub_str

    omid = format_ra_id(ra_counter)
    ra_counter += 1

    if "[" in pub_str and "]" in pub_str:
        name, ids = pub_str.split("[", 1)
        ids = ids.rstrip("]")

        if PUBLISHER_MODE == "replace":
            return f"{name.strip()} [{omid}]"
        else:  # append
            return f"{name.strip()} [{omid} {ids}]"
    else:
        return f"{pub_str} [{omid}]"


def process_id(id_value):
    global br_counter

    omid = format_br_id(br_counter)
    br_counter += 1

    return f"{omid} {id_value}"


# --- main loop ---
for file in INPUT_DIR.glob("*.csv"):
    with file.open("r", encoding="utf-8", newline="") as f_in:
        reader = csv.DictReader(f_in)
        fieldnames = reader.fieldnames

        chunk = []

        def write_chunk(chunk):
            global file_counter
            output_file = OUTPUT_DIR / f"output_{file_counter}.csv"
            with output_file.open("w", encoding="utf-8", newline="") as f_out:
                writer = csv.DictWriter(f_out, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(chunk)
            file_counter += 1

        for row in reader:
            row["id"] = process_id(row["id"])
            row["author"] = process_author(row["author"])
            row["publisher"] = process_publisher(row["publisher"])
            chunk.append(row)

            if len(chunk) == 3000:
                write_chunk(chunk)
                chunk = []

        if chunk:
            write_chunk(chunk)