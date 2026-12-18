import hashlib
import json
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker

PROJECT_ROOT = Path(__file__).resolve().parents[2]
INPUT_PATH = PROJECT_ROOT / "data" / "output" / "spotify_artist_tracks_since_2026.jsonl"
SCHEMA_PATH = PROJECT_ROOT / "validation" / "schemas" / "schema.json"
TRACK_FIELDS = (
    "id",
    "name",
    "artists",
    "duration_ms",
    "explicit",
    "disc_number",
    "track_number",
    "external_urls",
)
RECORD_FIELDS = (
    "event_type",
    "seed_artist_id",
    "seed_artist_name",
    "album_id",
    "album_name",
    "album_type",
    "album_group",
    "release_date",
    "release_date_precision",
    "track_id",
    "extracted_at_utc",
)


def transform_tracks(run_id: str, extracted_at_utc: str | None) -> Path:
    if not INPUT_PATH.exists():
        raise FileNotFoundError(f"Fichier d'ingestion absent: {INPUT_PATH}")

    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    validator = Draft202012Validator(schema, format_checker=FormatChecker())
    run_records: list[dict[str, Any]] = []
    seen_occurrences: set[tuple[str, str, str]] = set()

    with INPUT_PATH.open("r", encoding="utf-8") as stream:
        for line_number, line in enumerate(stream, start=1):
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"JSON invalide dans {INPUT_PATH}, ligne {line_number}: {exc.msg}"
                ) from exc

            errors = sorted(
                validator.iter_errors(record),
                key=lambda error: list(error.path),
            )
            if errors:
                details = "; ".join(
                    f"{'.'.join(map(str, error.path)) or '$'}: {error.message}"
                    for error in errors
                )
                raise ValueError(f"Enregistrement invalide, ligne {line_number}: {details}")

            if (
                extracted_at_utc is not None
                and record["extracted_at_utc"] != extracted_at_utc
            ):
                continue
            if record["track_id"] != record["track"]["id"]:
                raise ValueError(
                    f"track_id incohérent dans l'enregistrement ligne {line_number}"
                )

            occurrence = (
                record["seed_artist_id"],
                record["album_id"],
                record["track_id"],
            )
            if occurrence in seen_occurrences:
                continue
            seen_occurrences.add(occurrence)

            cleaned_record = {field: record[field] for field in RECORD_FIELDS}
            cleaned_record["track"] = {
                field: record["track"][field]
                for field in TRACK_FIELDS
                if field in record["track"]
            }
            run_records.append(cleaned_record)

    run_hash = hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:16]
    output_path = (
        PROJECT_ROOT / "data" / "output" / "airflow" / f"{run_hash}_tracks.jsonl"
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as stream:
        for record in run_records:
            stream.write(json.dumps(record, ensure_ascii=False) + "\n")

    print(f"Transformation terminée: {len(run_records)} occurrence(s) prête(s) pour Kafka")
    return output_path
