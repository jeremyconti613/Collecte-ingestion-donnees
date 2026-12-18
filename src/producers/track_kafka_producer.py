import json
from pathlib import Path
from typing import Any

from kafka import KafkaProducer


def occurrence_key(record: dict[str, Any]) -> str:
    return ":".join(
        (
            record["seed_artist_id"],
            record["album_id"],
            record["track_id"],
        )
    )


def publish_tracks(
    input_path: Path,
    bootstrap_servers: str,
    topic: str,
) -> int:
    if not input_path.exists():
        raise FileNotFoundError(f"Fichier transformé absent: {input_path}")
    if not bootstrap_servers.strip():
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS ne peut pas être vide")
    if not topic.strip():
        raise ValueError("KAFKA_TRACKS_TOPIC ne peut pas être vide")

    servers = [
        server.strip()
        for server in bootstrap_servers.split(",")
        if server.strip()
    ]
    if not servers:
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS ne contient aucun hôte")

    producer: KafkaProducer = KafkaProducer(
        bootstrap_servers=servers,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False,
        ).encode("utf-8"),
        acks="all",
        retries=5,
    )
    published = 0
    try:
        with input_path.open("r", encoding="utf-8") as stream:
            for line_number, line in enumerate(stream, start=1):
                if not line.strip():
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ValueError(
                        f"JSON invalide dans {input_path}, ligne {line_number}: {exc.msg}"
                    ) from exc

                producer.send(
                    topic,
                    key=occurrence_key(record),
                    value=record,
                ).get(timeout=60)
                published += 1
    finally:
        producer.close(timeout=60)

    print(f"Publication Kafka terminée: {published} message(s) envoyés vers {topic}")
    return published
