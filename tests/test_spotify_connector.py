import json
import unittest
from contextlib import closing
from unittest.mock import patch

import requests

from connectors.spotify_connector import SpotifyConnector, SpotifyRateLimitError


def response(status: int, body: dict, retry_after: str | None = None) -> requests.Response:
    result = requests.Response()
    result.status_code = status
    result._content = json.dumps(body).encode("utf-8")
    if retry_after is not None:
        result.headers["Retry-After"] = retry_after
    return result


class SpotifyConnectorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.connector = self.enterContext(closing(SpotifyConnector("client", "secret")))
        self.connector.access_token = "token"
        self.request = self.enterContext(patch.object(self.connector.session, "request"))
        self.sleep = self.enterContext(patch("connectors.spotify_connector.time.sleep"))

    def test_album_tracks_use_pages_of_50_and_respect_retry_after(self) -> None:
        tracks = [{"id": str(index)} for index in range(51)]
        self.request.side_effect = [
            response(429, {}, "2"),
            response(200, {"items": tracks[:50], "total": 51, "next": "next-page"}),
            response(200, {"items": tracks[50:], "total": 51, "next": None}),
        ]

        with self.assertLogs("connectors.spotify_connector", level="WARNING") as logs:
            self.assertEqual(list(self.connector.get_album_tracks("album")), tracks)

        self.sleep.assert_called_once_with(2)
        self.assertIn("HTTP 429", logs.output[0])
        self.assertEqual(
            [call.kwargs["params"] for call in self.request.call_args_list],
            [{"limit": 50, "offset": 0}, {"limit": 50, "offset": 0}, {"limit": 50, "offset": 50}],
        )

    def test_401_refreshes_token_before_retrying(self) -> None:
        self.request.side_effect = [
            response(401, {}),
            response(200, {"access_token": "new-token"}),
            response(200, {"items": []}),
        ]

        self.assertEqual(list(self.connector.get_artist_albums("artist")), [])
        first, auth, second = self.request.call_args_list
        self.assertEqual(first.kwargs["headers"]["Authorization"], "Bearer token")
        self.assertNotIn("Authorization", auth.kwargs["headers"])
        self.assertEqual(second.kwargs["headers"]["Authorization"], "Bearer new-token")

    def test_transient_failures_use_bounded_backoff(self) -> None:
        self.request.side_effect = [
            requests.Timeout(),
            response(503, {}),
            response(429, {}, "invalide"),
            response(200, {"items": []}),
        ]
        with self.assertLogs("connectors.spotify_connector", level="WARNING"):
            self.assertEqual(list(self.connector.get_artist_albums("artist")), [])

        self.assertEqual([call.args[0] for call in self.sleep.call_args_list], [1, 2, 4])

    def test_long_delay_or_exhausted_quota_do_not_block_worker(self) -> None:
        cases = [({}, 600, False), ({"error": {"reason": "QUOTA_EXCEEDED"}}, 20, True)]
        for body, delay, quota_exceeded in cases:
            with self.subTest(delay=delay, quota_exceeded=quota_exceeded):
                self.request.reset_mock()
                self.request.return_value = response(429, body, str(delay))

                with self.assertRaises(SpotifyRateLimitError) as error:
                    list(self.connector.get_artist_albums("artist"))

                self.request.assert_called_once()
                self.sleep.assert_not_called()
                self.assertEqual(error.exception.retry_after, delay)
                self.assertEqual(error.exception.quota_exceeded, quota_exceeded)
