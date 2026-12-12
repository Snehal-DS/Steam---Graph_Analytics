
from pathlib import Path
import hashlib
import csv

BASE = Path(__file__).resolve().parents[1]
SOURCE_DIR = BASE / "data" / "external"
OUTPUT_DIR = BASE / "data" / "processed"

OUTPUT_FILE = OUTPUT_DIR / "source_sha256_checksums.csv"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

if OUTPUT_FILE.exists():
    raise FileExistsError(
        f"Output already exists: {OUTPUT_FILE}\n"
        "Rename or inspect it before running again."
    )


def calculate_sha256(file_path):
    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


records = []

for file_path in SOURCE_DIR.rglob("*"):
    if not file_path.is_file():
        continue

    # Skip the 23,107 extracted review CSV files.
    if "reviews_raw" in file_path.parts:
        continue

    relative_path = file_path.relative_to(BASE)

    print(f"Hashing: {relative_path}")

    records.append({
        "filename": file_path.name,
        "relative_path": str(relative_path),
        "size_bytes": file_path.stat().st_size,
        "sha256": calculate_sha256(file_path)
    })


with open(
    OUTPUT_FILE,
    "w",
    newline="",
    encoding="utf-8"
) as file:
    writer = csv.DictWriter(
        file,
        fieldnames=[
            "filename",
            "relative_path",
            "size_bytes",
            "sha256"
        ]
    )

    writer.writeheader()
    writer.writerows(records)


print("\n========== CHECKSUM REPORT ==========")
print("Files hashed:", len(records))
print("Output:", OUTPUT_FILE)
print("SHA-256 checksum generation completed.")
