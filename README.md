# Cloud Engineering — Kafka, OpenSearch, NiFi, BigQuery & BigQuery ML

> **Rapport de Cloud Engineering** — M2 MOSEF  
> Auteurs : Juan, Victoria, Tasnim, Jorel, Melina, Amel

## Presentation

Ce projet met en place une **chaine complete de traitement de donnees** dans un contexte cloud, articulee autour de deux parcours complementaires :

1. **Data Streaming** — ingestion d'evenements via Kafka, indexation dans OpenSearch et visualisation en quasi temps reel
2. **Analytique Cloud** — stockage dans BigQuery, requetes SQL, clustering K-means avec BigQuery ML et creation d'une vue analytique metier

L'objectif est de montrer comment le cloud constitue un ecosysteme complet d'ingestion, de transformation, d'analyse et de restitution des donnees.

## Architecture

```
┌─────────────┐     ┌───────────┐     ┌──────────────┐     ┌─────────────┐
│  Producteur │────>│   Kafka   │────>│ Consommateur │────>│ OpenSearch  │
│   (Python)  │     │  (Topic)  │     │   (Python)   │     │ (Dashboard) │
└─────────────┘     └───────────┘     └──────────────┘     └─────────────┘
                          │
                          │  (alternative)
                          v
                    ┌───────────┐
                    │   NiFi    │──────────> OpenSearch
                    └───────────┘

┌──────────────┐     ┌───────────┐     ┌──────────────┐     ┌─────────────────┐
│ Donnees JSON │────>│ BigQuery  │────>│ BigQuery ML  │────>│ Vue analytique  │
│              │     │ (GCP)     │     │  (K-means)   │     │ (CA par zone)   │
└──────────────┘     └───────────┘     └──────────────┘     └─────────────────┘
```

## Parcours 1 : Pipeline Kafka & OpenSearch

### Producteur Kafka

Un script Python envoie des messages JSON (localisation, prix, type de produit, timestamp) vers un topic Kafka :

```python
from kafka import KafkaProducer
import json
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

message = {
    "location": "14.76, -14.76",
    "prix": 10.5,
    "typeproduit": "fruit",
    "agent_timestamp": datetime.utcnow().isoformat()
}

producer.send('streaming-sales', value=message)
producer.flush()
```

### Consommateur Kafka → OpenSearch

Un second script lit les messages du topic et les indexe dans OpenSearch :

```python
from kafka import KafkaConsumer
from opensearchpy import OpenSearch
import json

consumer = KafkaConsumer(
    'streaming-sales',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

client = OpenSearch(hosts=[{"host": "localhost", "port": 9200}], http_compress=True)

for msg in consumer:
    client.index(index='streaming-sales-index', body=msg.value)
```

### Mapping OpenSearch

```json
PUT streaming-sales-index
{
  "mappings": {
    "properties": {
      "location":        { "type": "geo_point" },
      "prix":            { "type": "float" },
      "typeproduit":     { "type": "text" },
      "agent_timestamp": { "type": "date" }
    }
  }
}
```

### Automatisation avec NiFi

NiFi permet d'automatiser le flux **Kafka → OpenSearch** via une interface graphique, sans scripts manuels. Il offre une meilleure lisibilite du pipeline et une supervision visuelle du flux.

## Parcours 2 : Stockage et Analyse dans GCP

### Chargement dans BigQuery

Les donnees sont inserees au format JSON dans la table `mosefadata.streamingsell` via le SDK Python Google Cloud.

### Clustering K-means (BigQuery ML)

Un modele de clustering segmente les ventes par zone geographique :

```sql
CREATE OR REPLACE MODEL `mosefadata.mymodel`
OPTIONS(
  MODEL_TYPE = 'KMEANS',
  NUM_CLUSTERS = 4,
  STANDARDIZE_FEATURES = TRUE
) AS
SELECT
  CAST(SPLIT(location, ',')[OFFSET(0)] AS FLOAT64) AS longitude,
  CAST(SPLIT(location, ',')[OFFSET(1)] AS FLOAT64) AS latitude
FROM `mosefadata.streamingsell`;
```

### Vue analytique

Une vue calcule le **chiffre d'affaires**, le **nombre de ventes** et le **prix moyen** par zone geographique et type de produit :

```sql
SELECT
  CONCAT('Zone ', CAST(centroid_id + 1 AS STRING)) AS zone,
  typeproduit,
  SUM(prix) AS chiffre_affaire_total,
  COUNT(*) AS nombre_ventes,
  AVG(prix) AS prix_moyen
FROM ML.PREDICT(MODEL `mosefadata.mymodel`, TABLE base)
GROUP BY zone, typeproduit;
```

## Stack technique

| Composant | Role |
|-----------|------|
| **Apache Kafka** | Bus de messages pour le streaming d'evenements |
| **OpenSearch** | Indexation, recherche et visualisation (dashboards) |
| **Apache NiFi** | Orchestration low-code du pipeline de donnees |
| **Google BigQuery** | Entrepot de donnees cloud (stockage + SQL) |
| **BigQuery ML** | Machine learning integre (clustering K-means) |
| **Python** | Scripts producteur / consommateur / chargement |

## Documentation

Les documents complets du projet sont disponibles dans le dossier [`docs/`](docs/) :

| Fichier | Description |
|---------|-------------|
| [`rapport.pdf`](docs/rapport.pdf) | Rapport complet du projet (18 pages) |
| [`slides.pdf`](docs/slides.pdf) | Slides de presentation |

## Contexte

Ce projet a ete realise dans le cadre du cours de **Cloud Engineering** du Master 2 MOSEF. Il illustre les grands enjeux du cloud data engineering : fluidite des flux, structuration des schemas, stockage scalable, analyse SQL et restitution de resultats utiles a la decision.
