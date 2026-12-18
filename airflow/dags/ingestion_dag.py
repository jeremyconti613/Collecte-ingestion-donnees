import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

PROJECT_ROOT = Path(
    os.getenv(
        "AIRFLOW_PROJECT_ROOT",
        str(Path(__file__).resolve().parents[2]),
    )
)
sys.path.insert(0, str(PROJECT_ROOT))

from src.producers.track_producer import run_ingestion


@dag(
    dag_id="spotify_tracks_ingestion",
    description="Collecte, transformation et publication des titres Spotify",
    schedule="@daily",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["spotify", "kafka", "ingestion"],
)
def spotify_tracks_ingestion():
    @task(task_id="extract_spotify_tracks")
    def extract_tracks() -> dict[str, str]:
        context = get_current_context()
        dag_run = context["dag_run"]
        run_id = dag_run.run_id
        run_started_at = dag_run.start_date or datetime.now(timezone.utc)
        extracted_at_utc = run_started_at.astimezone(timezone.utc).isoformat()
        run_ingestion(extracted_at_utc)
        return {
            "run_id": run_id,
            "extracted_at_utc": extracted_at_utc,
        }

    @task(task_id="clean_and_transform_tracks")
    def clean_and_transform_tracks(run_metadata: dict[str, str]) -> str:
        from src.producers.track_transformer import transform_tracks

        output_path = transform_tracks(
            run_id=run_metadata["run_id"],
            extracted_at_utc=run_metadata["extracted_at_utc"],
        )
        return str(output_path)

    @task(task_id="publish_tracks_to_kafka")
    def publish_tracks_to_kafka(transformed_path: str) -> int:
        from src.producers.track_kafka_producer import publish_tracks

        return publish_tracks(
            input_path=Path(transformed_path),
            bootstrap_servers=os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS",
                "localhost:9092",
            ),
            topic=os.getenv("KAFKA_TRACKS_TOPIC", "spotify-tracks"),
        )

    publish_tracks_to_kafka(clean_and_transform_tracks(extract_tracks()))


dag = spotify_tracks_ingestion()
