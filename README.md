# Collecte incrémentale de titres Spotify

## Objectif

Collecter les titres des 200 artistes source sélectionnés, dont les albums ont une date de sortie Spotify au 1er janvier 2026 ou après. Chaque occurrence par artiste, album et titre est enregistrée avec sa date d'extraction UTC.

La Web API Spotify ne fournit pas de classement exhaustif des artistes les plus populaires. Le périmètre est donc une liste fixe de 200 IDs Spotify dans `data/input/spotify_track_seed_artists.json`, conservée à l’identique entre les relances.

## Fonctionnement

Le connecteur s'authentifie avec OAuth Client Credentials, récupère par pages de 10 les albums, singles, compilations et apparitions des artistes, puis lit leurs titres par pages de 50. Il ne s'arrête pas au premier album ancien : Spotify ne garantit pas l'ordre des dates. Une réédition peut être considérée comme une sortie récente et les dates absentes ou invalides sont ignorées. La liste de titres d'un album partagé par plusieurs artistes source peut être réutilisée sans fusionner leurs occurrences.

Le résultat est ajouté à `data/output/spotify_artist_tracks_since_2026.jsonl`, un objet JSON par ligne. La clé d'idempotence est `(seed_artist_id, album_id, track_id)`: les occurrences déjà collectées sont ignorées, mais un même titre sur plusieurs albums est conservé. En cas d'interruption, les lignes déjà écrites restent présentes et la relance continue sans les dupliquer.

## Configuration et exécution

Le fichier `.env` local doit contenir les identifiants Spotify Developer et :

```dotenv
SPOTIFY_TRACK_ARTIST_LIMIT=200
```

Ne partagez pas les identifiants et ne les commitez pas. Le fichier `.env` est ignoré par Git.

Depuis la racine du dépôt, exécuter :

```powershell
python src\producers\track_producer.py
python validation\validate.py
```

La collecte peut être longue et reste soumise aux quotas Spotify. Le validateur lit le fichier incrémental généré.

## Orchestration Airflow et publication Kafka

Le DAG `spotify_tracks_ingestion`, défini dans `airflow/dags/ingestion_dag.py`, s'exécute chaque jour et expose trois tâches dans l'interface Airflow :

1. `extract_spotify_tracks` récupère les nouvelles occurrences Spotify et les ajoute au fichier incrémental.
2. `clean_and_transform_tracks` valide les enregistrements avec le schéma JSON, retire les champs Spotify non retenus et prépare le lot de l'exécution.
3. `publish_tracks_to_kafka` publie chaque occurrence dans Kafka avec une clé basée sur l'artiste source, l'album et le titre; la tâche attend l'accusé de réception du broker.

Pour tester le nettoyage et Kafka sans appeler Spotify, déclenchez une exécution manuelle avec la configuration `{"use_existing_data": true}`. Ce mode réutilise tous les enregistrements du JSONL existant au lieu de filtrer sur l'horodatage du run :

```powershell
docker compose exec airflow airflow dags trigger spotify_tracks_ingestion --conf '{"use_existing_data": true}'
```

### Quand l'extraction prend du temps

Dans les logs de `extract_spotify_tracks`, la dernière ligne `Extraction N/200` indique quel artiste est en cours de traitement. Les attentes avant un nouvel appel Spotify sont aussi journalisées. Une tentative est limitée à deux heures et Airflow peut réessayer une fois, après cinq minutes. Si Spotify annonce un quota épuisé ou demande une attente supérieure à cinq minutes, la tâche échoue sans retry automatique : attendez le délai affiché.

Pour reprendre une extraction en échec, utilisez **Clear** sur `extract_spotify_tracks` et ses tâches aval **dans la même exécution**, plutôt que de déclencher un nouveau run. Le checkpoint dans `data/output/airflow/` permet d'ignorer les artistes terminés et de conserver le même horodatage de lot. Les occurrences déjà écrites par un run abandonné restent dans le fichier brut, mais un nouveau run ne les republie pas automatiquement.

### Démarrage local avec Docker Compose

Le fichier `docker-compose.yml` démarre un Airflow autonome, un broker Kafka local et Kafka UI pour parcourir les topics et les messages. Le Dockerfile installe les dépendances Python de `requirements.txt` dans l'image Airflow. Le fichier `.env` à la racine est chargé par Airflow : ajoutez-y `SPOTIFY_CLIENT_ID` et `SPOTIFY_CLIENT_SECRET` avant le démarrage.

Depuis la racine du dépôt :

```powershell
docker compose up --build -d
docker compose logs airflow
```

Ouvrez [http://localhost:8080](http://localhost:8080) pour Airflow et [http://localhost:8081](http://localhost:8081) pour Kafka UI. Airflow génère les identifiants de son compte initial; récupérez le mot de passe dans les logs du service `airflow`. Le DAG apparaît sous `spotify_tracks_ingestion` et est créé en pause pour éviter une collecte involontaire. Dépausez-le dans l'interface, puis déclenchez-le manuellement pour exécuter les trois étapes. Dans Kafka UI, sélectionnez le cluster `local` puis le topic `spotify-tracks`. Le broker est accessible depuis l'hôte sur `localhost:29092`; le DAG utilise l'adresse interne `kafka:9092`.

L'instance Compose est destinée au développement local (Airflow `SequentialExecutor` avec SQLite). Le dépôt et `data/output` sont partagés avec le conteneur pour que le DAG puisse importer les connecteurs et conserver les résultats. Les lots transformés restent sous `data/output/airflow/`, ignoré par Git. Arrêtez les services avec `docker compose down`; les volumes Airflow et Kafka sont conservés.

## Dashboard

Démarrer le serveur depuis la racine :

```powershell
python -m http.server 8000
```

Puis ouvrir [http://localhost:8000/dashboard/](http://localhost:8000/dashboard/). Le dashboard affiche tous les titres dans une liste unique, avec album, date, artistes crédités et lien Spotify. La recherche permet de filtrer par titre, artiste ou album.
