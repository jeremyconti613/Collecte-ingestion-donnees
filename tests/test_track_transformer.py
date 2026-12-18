import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from src.producers import track_transformer


class TrackTransformerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.input_path = self.root / "source.jsonl"

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def make_record(self, extracted_at_utc: str) -> dict:
        return {
            "event_type": "spotify.artist.album_track",
            "seed_artist_id": "artist-1",
            "seed_artist_name": "Artist",
            "album_id": "album-1",
            "album_name": "Album",
            "album_type": "album",
            "album_group": "album",
            "release_date": "2026-01-01",
            "release_date_precision": "day",
            "track_id": "track-1",
            "track": {
                "id": "track-1",
                "name": "Track",
                "artists": [],
                "raw_spotify_field": "discard me",
            },
            "extracted_at_utc": extracted_at_utc,
        }

    def test_only_transforms_current_run_and_projects_track_fields(self) -> None:
        run_timestamp = "2026-01-01T00:00:00+00:00"
        records = [
            self.make_record(run_timestamp),
            self.make_record(run_timestamp),
            self.make_record("2025-12-31T23:59:59+00:00"),
        ]
        self.input_path.write_text(
            "".join(json.dumps(record) + "\n" for record in records),
            encoding="utf-8",
        )

        with (
            patch.object(track_transformer, "PROJECT_ROOT", self.root),
            patch.object(track_transformer, "INPUT_PATH", self.input_path),
        ):
            output_path = track_transformer.transform_tracks("run-1", run_timestamp)

        output_records = [
            json.loads(line)
            for line in output_path.read_text(encoding="utf-8").splitlines()
        ]
        self.assertEqual(len(output_records), 1)
        self.assertNotIn("raw_spotify_field", output_records[0]["track"])

    def test_rejects_mismatched_track_id(self) -> None:
        record = self.make_record("2026-01-01T00:00:00+00:00")
        record["track_id"] = "different-id"
        self.input_path.write_text(json.dumps(record) + "\n", encoding="utf-8")

        with (
            patch.object(track_transformer, "PROJECT_ROOT", self.root),
            patch.object(track_transformer, "INPUT_PATH", self.input_path),
            self.assertRaisesRegex(ValueError, "track_id incohérent"),
        ):
            track_transformer.transform_tracks(
                "run-1",
                "2026-01-01T00:00:00+00:00",
            )

    def test_transforms_all_existing_batches_when_timestamp_is_none(self) -> None:
        first_record = self.make_record("2026-01-01T00:00:00+00:00")
        second_record = self.make_record("2026-02-01T00:00:00+00:00")
        second_record["seed_artist_id"] = "artist-2"
        second_record["track_id"] = "track-2"
        second_record["track"]["id"] = "track-2"
        self.input_path.write_text(
            json.dumps(first_record) + "\n" + json.dumps(second_record) + "\n",
            encoding="utf-8",
        )

        with (
            patch.object(track_transformer, "PROJECT_ROOT", self.root),
            patch.object(track_transformer, "INPUT_PATH", self.input_path),
        ):
            output_path = track_transformer.transform_tracks("all-data", None)

        output_records = [
            json.loads(line)
            for line in output_path.read_text(encoding="utf-8").splitlines()
        ]
        self.assertEqual(len(output_records), 2)


if __name__ == "__main__":
    unittest.main()
