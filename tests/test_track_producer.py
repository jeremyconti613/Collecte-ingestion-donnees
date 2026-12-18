import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from connectors.spotify_connector import SpotifyAPIError, SpotifyConnector
from src.producers import track_producer, track_transformer


FIRST_ATTEMPT = "2026-02-01T10:00:00+00:00"
SECOND_ATTEMPT = "2026-02-01T10:05:00+00:00"
ARTISTS = [{"id": "artist-1", "name": "Artiste 1"}, {"id": "artist-2", "name": "Artiste 2"}]


def album(album_id: str, release_date: str = "2026-01-01") -> dict:
    return {
        "id": album_id,
        "name": album_id,
        "album_type": "album",
        "album_group": "album",
        "release_date": release_date,
        "release_date_precision": "day",
    }


def read_records(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


class TrackProducerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.output = self.root / "tracks.jsonl"
        self.checkpoint_dir = self.root / "airflow"
        self.connector = Mock(spec=SpotifyConnector)
        self.connector.get_album_tracks.side_effect = lambda album_id: [
            {"id": f"track-{album_id}", "name": "Titre", "artists": []}
        ]

    def test_shared_album_keeps_both_occurrences_with_one_track_fetch(self) -> None:
        self.connector.get_artist_albums.return_value = [
            album("ancien", "2025-01-01"),
            album("commun"),
        ]

        track_producer.append_new_tracks(self.connector, ARTISTS, self.output, FIRST_ATTEMPT)

        self.connector.get_album_tracks.assert_called_once_with("commun")
        records = read_records(self.output)
        self.assertEqual([row["seed_artist_id"] for row in records], ["artist-1", "artist-2"])
        self.assertEqual([row["album_id"] for row in records], ["commun", "commun"])
        self.assertFalse(self.checkpoint_dir.exists())

    def test_retry_resumes_incomplete_artist_and_preserves_whole_run_for_transform(self) -> None:
        def interrupted_albums(artist_id: str):
            yield album("commun")
            if artist_id == "artist-2":
                raise SpotifyAPIError("interruption simulée")

        self.enterContext(patch.object(track_producer, "TRACK_OUTPUT_PATH", self.output))
        self.enterContext(patch.object(track_producer, "load_dotenv"))
        self.enterContext(patch.object(track_producer, "load_seed_artists", return_value=ARTISTS))
        self.enterContext(patch.object(track_producer, "SpotifyConnector", return_value=self.connector))

        self.connector.get_artist_albums.side_effect = interrupted_albums
        with self.assertRaises(SpotifyAPIError):
            track_producer.run_ingestion(FIRST_ATTEMPT, run_id="run")
        self.connector.close.assert_called_once()
        self.connector.get_album_tracks.assert_called_once_with("commun")
        self.assertEqual(len(read_records(self.output)), 2)
        checkpoint, = self.checkpoint_dir.glob("*_extract.json")
        self.assertEqual(
            json.loads(checkpoint.read_text(encoding="utf-8"))["completed_artist_ids"],
            ["artist-1"],
        )

        self.connector.reset_mock()
        self.connector.get_artist_albums.side_effect = None
        self.connector.get_artist_albums.return_value = [album("commun"), album("nouveau")]
        extracted_at = track_producer.run_ingestion(SECOND_ATTEMPT, run_id="run")
        self.connector.get_artist_albums.assert_called_once_with("artist-2")
        self.assertEqual(extracted_at, FIRST_ATTEMPT)

        with (
            patch.object(track_transformer, "PROJECT_ROOT", self.root),
            patch.object(track_transformer, "INPUT_PATH", self.output),
        ):
            transformed = read_records(track_transformer.transform_tracks("run", extracted_at))
        self.assertEqual(
            [(row["seed_artist_id"], row["album_id"]) for row in transformed],
            [("artist-1", "commun"), ("artist-2", "commun"), ("artist-2", "nouveau")],
        )
        self.assertTrue(all(row["extracted_at_utc"] == FIRST_ATTEMPT for row in transformed))
