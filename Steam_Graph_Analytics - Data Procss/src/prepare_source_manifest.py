
from pathlib import Path
import csv

BASE = Path(__file__).resolve().parents[1]
CHECKSUM_FILE = BASE / "data" / "processed" / "source_sha256_checksums.csv"
OUTPUT_FILE = BASE / "data" / "processed" / "source_manifest.csv"

if not CHECKSUM_FILE.exists():
    raise FileNotFoundError(CHECKSUM_FILE)

if OUTPUT_FILE.exists():
    raise FileExistsError(
        f"{OUTPUT_FILE} already exists. Inspect it before replacing."
    )

SCGREC_URL = (
    "https://drive.google.com/file/d/"
    "1F9kr_YWimBtexJEH-zkDzCOwl1q7GmFp/view"
)

SCGREC_REPO = "https://github.com/YangLiangwei/SCGRec"

MENDELEY_URL = "https://data.mendeley.com/datasets/jxy85cr3th/2"

records = []

with open(CHECKSUM_FILE, newline="", encoding="utf-8-sig") as file:
    for item in csv.DictReader(file):
        path = item["relative_path"].replace("/", "\\")
        lower_path = path.lower()

        if "\\scgrec\\" in lower_path:
            dataset = "SCGRec Steam dataset"
            source_url = SCGREC_URL
            related_repository = SCGREC_REPO
            licence = (
                "Not specified in the linked repository/paper page; "
                "verify with authors"
            )

        elif "\\steam_reviews_2020_2024\\" in lower_path:
            dataset = "Steam Games Metadata and Player Reviews (2020-2024)"
            source_url = MENDELEY_URL
            related_repository = ""
            licence = "CC BY 4.0"

        elif "\\fronkongames\\" in lower_path:
            dataset = "FronkonGames Steam catalogue"
            source_url = "To be verified"
            related_repository = ""
            licence = "To be verified"

        else:
            dataset = "Other external source"
            source_url = "To be verified"
            related_repository = ""
            licence = "To be verified"

        records.append({
            "dataset": dataset,
            "source_url": source_url,
            "related_repository": related_repository,
            "licence": licence,
            "downloaded_filename": item["filename"],
            "relative_path": item["relative_path"],
            "size_bytes": item["size_bytes"],
            "sha256": item["sha256"]
        })

fields = [
    "dataset",
    "source_url",
    "related_repository",
    "licence",
    "downloaded_filename",
    "relative_path",
    "size_bytes",
    "sha256"
]

with open(
    OUTPUT_FILE,
    "w",
    newline="",
    encoding="utf-8"
) as file:
    writer = csv.DictWriter(file, fieldnames=fields)
    writer.writeheader()
    writer.writerows(records)

print("SOURCE MANIFEST COMPLETED")
print("Files documented:", len(records))
print("Output:", OUTPUT_FILE)

for dataset in sorted(set(row["dataset"] for row in records)):
    count = sum(row["dataset"] == dataset for row in records)
    print(f"{dataset}: {count} files")
