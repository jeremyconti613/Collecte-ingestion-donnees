import logging
import time
from typing import Iterator, Optional

import requests


logger = logging.getLogger(__name__)


class SpotifyAPIError(RuntimeError):
    pass


class SpotifyRateLimitError(SpotifyAPIError):
    def __init__(self, url: str, retry_after: int, quota_exceeded: bool) -> None:
        self.retry_after = retry_after
        self.quota_exceeded = quota_exceeded
        reason = "quota épuisé" if quota_exceeded else "débit limité"
        super().__init__(f"Spotify HTTP 429 sur {url} ({reason}) : réessayer dans {retry_after} s")


class SpotifyConnector:
    AUTH_URL = "https://accounts.spotify.com/api/token"
    ARTISTS_URL = "https://api.spotify.com/v1/artists"
    ALBUMS_URL = "https://api.spotify.com/v1/albums"

    def __init__(
        self,
        client_id: str,
        client_secret: str,
        timeout: int = 30,
        max_retries: int = 4,
    ) -> None:
        if not client_id or not client_secret:
            raise ValueError(
                "SPOTIFY_CLIENT_ID and SPOTIFY_CLIENT_SECRET are required"
            )
        self.client_id = client_id
        self.client_secret = client_secret
        self.timeout = timeout
        self.max_retries = max_retries
        self.access_token: Optional[str] = None
        self.session = requests.Session()

    def close(self) -> None:
        self.session.close()

    def get_artist_albums(
        self,
        artist_id: str,
        page_size: int = 10,
    ) -> Iterator[dict]:
        if not artist_id:
            raise ValueError("artist_id is required")
        if not 1 <= page_size <= 10:
            raise ValueError("page_size must be between 1 and 10")
        offset = 0
        seen_album_ids = set()
        while True:
            response = self._request(
                "GET",
                f"{self.ARTISTS_URL}/{artist_id}/albums",
                bearer=True,
                params={
                    "include_groups": "album,single,compilation,appears_on",
                    "limit": page_size,
                    "offset": offset,
                },
            )
            result = response.json()
            albums = result.get("items", [])
            if not albums:
                break

            for album in albums:
                album_id = album.get("id")
                if album_id and album_id not in seen_album_ids:
                    seen_album_ids.add(album_id)
                    yield album

            offset += len(albums)
            total = result.get("total")
            if not result.get("next") or (total is not None and offset >= total):
                break

    def get_album_tracks(
        self,
        album_id: str,
        page_size: int = 50,
    ) -> Iterator[dict]:
        if not album_id:
            raise ValueError("album_id is required")
        if not 1 <= page_size <= 50:
            raise ValueError("page_size must be between 1 and 50")
        offset = 0
        while True:
            response = self._request(
                "GET",
                f"{self.ALBUMS_URL}/{album_id}/tracks",
                bearer=True,
                params={"limit": page_size, "offset": offset},
            )
            result = response.json()
            tracks = result.get("items", [])
            if not tracks:
                break

            yield from tracks
            offset += len(tracks)
            total = result.get("total")
            if not result.get("next") or (total is not None and offset >= total):
                break

    def authenticate(self) -> None:
        response = self._request(
            "POST",
            self.AUTH_URL,
            data={"grant_type": "client_credentials"},
            auth=(self.client_id, self.client_secret),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        payload = response.json()
        self.access_token = payload.get("access_token")
        if not self.access_token:
            raise SpotifyAPIError("Spotify authentication did not return an access token")

    def _request(
        self, method: str, url: str, *, bearer: bool = False, **kwargs
    ) -> requests.Response:
        if bearer and not self.access_token:
            self.authenticate()

        headers = kwargs.pop("headers", {})
        refreshed = False
        for attempt in range(self.max_retries):
            last_attempt = attempt == self.max_retries - 1
            delay = 2**attempt
            if bearer:
                headers = {**headers, "Authorization": f"Bearer {self.access_token}"}
            try:
                response = self.session.request(
                    method, url, timeout=self.timeout, headers=headers, **kwargs
                )
            except requests.RequestException as exc:
                if last_attempt:
                    raise SpotifyAPIError(
                        f"{method} {url} : échec réseau après {self.max_retries} tentatives"
                    ) from exc
                reason = type(exc).__name__
            else:
                status = response.status_code
                if status == 401 and bearer and not refreshed and not last_attempt:
                    self.authenticate()
                    refreshed = True
                    continue
                if status == 429:
                    try:
                        delay = max(0, int(response.headers.get("Retry-After", delay)))
                    except ValueError:
                        pass
                    try:
                        body = response.json()
                    except ValueError:
                        body = None
                    error = body.get("error") if isinstance(body, dict) else None
                    quota_exceeded = isinstance(error, dict) and error.get("reason") == "QUOTA_EXCEEDED"
                    if quota_exceeded or last_attempt or delay > 60:
                        raise SpotifyRateLimitError(url, delay, quota_exceeded)
                elif response.ok:
                    return response
                elif not 500 <= status < 600 or last_attempt:
                    raise SpotifyAPIError(
                        f"{method} {url} : HTTP {status} — {response.text[:500]}"
                    )
                reason = f"HTTP {status}"

            logger.warning(
                "%s %s : %s, nouvelle tentative dans %s s (%s/%s)",
                method, url, reason, delay, attempt + 1, self.max_retries,
            )
            time.sleep(delay)

        raise SpotifyAPIError(f"{method} {url} : aucune tentative configurée")
