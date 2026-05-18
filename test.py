import csv
from pathlib import Path

input_path = Path("dir/input/index/0.csv")
output_path = Path("dir/input/index/0_with_id.csv")

with input_path.open("r", encoding="utf-8", newline="") as f_in, \
     output_path.open("w", encoding="utf-8", newline="") as f_out:

    reader = csv.DictReader(f_in)
    fieldnames = ["id"] + reader.fieldnames

    writer = csv.DictWriter(f_out, fieldnames=fieldnames, quoting=csv.QUOTE_ALL)
    writer.writeheader()

    for i, row in enumerate(reader):
        row["id"] = i
        writer.writerow(row)