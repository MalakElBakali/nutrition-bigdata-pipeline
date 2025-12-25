# 🍎 Nutrition Big Data Pipeline

## 📋 Description du Projet

Pipeline Big Data complet pour l'analyse en temps réel des habitudes alimentaires et leur impact sur le corps humain.

### 🎯 Objectifs
- Ingestion de données nutritionnelles en temps réel via Kafka
- Traitement streaming avec Spark (Scala)
- Stockage distribué dans HDFS
- Requêtage SQL avec Hive/Impala
- Visualisation interactive des métriques

---

## 🏗️ Architecture

```
┌─────────────┐
│   Kafka     │  ← Ingestion temps réel (Producer Python)
│  (topics)   │
└──────┬──────┘
       │
       ↓
┌─────────────┐
│   Spark     │  ← Traitement Streaming (Scala)
│ Streaming   │    - Agrégations
│   (Scala)   │    - Détections d'excès
└──────┬──────┘    - Fenêtres glissantes
       │
       ↓
┌─────────────┐
│    HDFS     │  ← Stockage distribué
│  (Parquet)  │    - Partitionné par date/âge
└──────┬──────┘
       │
       ↓
┌─────────────┐
│Hive/Impala  │  ← Requêtage SQL
│   (SQL)     │    - Analytics
└──────┬──────┘    - Agrégations
       │
       ↓
┌─────────────┐
│ Dashboard   │  ← Visualisation
│ (Streamlit) │    - Métriques temps réel
└─────────────┘    - Graphiques interactifs
```

---

## 🛠️ Technologies Utilisées

| Composant | Technologie | Rôle |
|-----------|-------------|------|
| **Ingestion** | Apache Kafka | File de messages temps réel |
| **Traitement** | Apache Spark (Scala) | Streaming + Batch processing |
| **Stockage** | HDFS | Système de fichiers distribué |
| **Requêtage** | Hive/Impala | SQL distribué |
| **Coordination** | Zookeeper | Orchestration Kafka |
| **Visualisation** | Streamlit + Plotly | Dashboard interactif |
| **Conteneurisation** | Docker Compose | Déploiement simplifié |

---

## 📦 Prérequis

- Docker & Docker Compose (v20+)
- 8 GB RAM minimum
- 20 GB d'espace disque
- Ports disponibles: 9092, 8080, 9870, 10000, 8501

---

## 🚀 Installation et Lancement

### 1️⃣ Cloner le projet
```bash
git clone https://github.com/MalakElBakali/nutrition-bigdata-pipeline.git
cd nutrition-bigdata-pipeline
```

### 2️⃣ Démarrer l'infrastructure
```bash
# Lancer tous les services
docker-compose up -d

# Vérifier que tous les conteneurs sont up
docker-compose ps
```

### 3️⃣ Initialiser HDFS
```bash
chmod +x scripts/init_hdfs.sh
./scripts/init_hdfs.sh
```

### 4️⃣ Créer les tables Hive
```bash
docker exec -it hive-server beeline -u jdbc:hive2://localhost:10000 -f /opt/hive/scripts/create_tables.hql
```

### 5️⃣ Lancer le job Spark Streaming
```bash
docker exec -it spark-master spark-submit \
  --class NutritionStreaming \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /opt/spark-apps/streaming/nutrition_streaming.jar
```

---

## 🌐 Accès aux Interfaces

| Service | URL | Description |
|---------|-----|-------------|
| **Kafka UI** | - | Topics via CLI |
| **Spark Master UI** | http://localhost:8080 | Monitoring Spark |
| **HDFS NameNode** | http://localhost:9870 | Browse HDFS |
| **Hive Server** | jdbc:hive2://localhost:10000 | Connexion SQL |
| **Dashboard** | http://localhost:8501 | Visualisation |
| **Airflow** | http://localhost:8081 | Orchestration (optionnel) |

---

## 📊 Structure des Données

### Événement Nutritionnel
```json
{
  "user_id": "U45",
  "age": 28,
  "gender": "F",
  "meal_type": "dinner",
  "calories": 820,
  "proteins": 35,
  "fats": 30,
  "carbs": 90,
  "sugars": 45,
  "fiber": 8,
  "sodium": 1200,
  "timestamp": "2025-01-10T20:30:00"
}
```

### Profil Utilisateur (statique)
```csv
user_id,age,gender,weight_kg,height_cm,bmi,activity_level,health_goal
U1,25,M,75,178,23.7,moderate,maintain
```

---

## 🔍 Requêtes Analytiques Clés

### Calories moyennes par groupe d'âge
```sql
SELECT age_group, gender, AVG(calories) as avg_calories
FROM nutrition_events
GROUP BY age_group, gender;
```

### Profils à risque (excès répétés)
```sql
SELECT user_id, COUNT(*) as excess_count, AVG(calories)
FROM nutrition_events
WHERE is_excess_calories = true
GROUP BY user_id
HAVING COUNT(*) > 3;
```

### Tendances hebdomadaires
```sql
SELECT WEEKOFYEAR(date) as week, AVG(calories)
FROM nutrition_events
GROUP BY WEEKOFYEAR(date)
ORDER BY week DESC;
```

---

## 📈 Indicateurs Calculés

### Métriques en Temps Réel
- **Apports caloriques moyens** par jour/utilisateur
- **Détection d'excès** (sucre > 50g, lipides > 40g, calories > 1000)
- **Fenêtres glissantes** sur 7 jours
- **Profils à risque** (excès répétés)

### Métriques Agrégées
- Distribution des nutriments (protéines, lipides, glucides)
- Comparaison hommes/femmes
- Impact du niveau d'activité sur les apports
- Corrélation IMC et calories

---

## 🧪 Tests

### Vérifier le pipeline de bout en bout
```bash
# 1. Vérifier que Kafka reçoit des messages
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic nutrition-events \
  --from-beginning --max-messages 10

# 2. Vérifier l'écriture dans HDFS
docker exec namenode hdfs dfs -ls /nutrition/raw_events

# 3. Interroger Hive
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 \
  -e "SELECT COUNT(*) FROM nutrition_db.nutrition_events;"

# 4. Vérifier le dashboard
curl http://localhost:8501
```

---

## 📁 Organisation du Code

```
nutrition-bigdata-pipeline/
├── docker-compose.yml          # Orchestration
├── data/                       # Données statiques
├── kafka/producer/             # Générateur de données
├── spark/streaming/            # Code Scala Spark
├── hive/                       # Scripts SQL
├── visualization/              # Dashboard Streamlit
├── scripts/                    # Utilitaires
└── docs/                       # Documentation
```

---

## 🎓 Points d'Apprentissage Démontrés

### ✅ Apache Spark
- [x] RDD (transformations map/reduce)
- [x] DataFrame (SQL-like operations)
- [x] Spark SQL (requêtes structurées)
- [x] Spark Streaming (traitement temps réel)

### ✅ Scala
- [x] Syntaxe de base
- [x] Fonctions et transformations
- [x] Classes et objects
- [x] Intégration Spark native

### ✅ Apache Kafka
- [x] Topics
- [x] Producers (génération de données)
- [x] Consumers (Spark Streaming)
- [x] Streaming temps réel

### ✅ Hive/Impala
- [x] SQL distribué
- [x] Tables externes
- [x] Partitionnement
- [x] Requêtes massives

### ✅ HDFS
- [x] Stockage distribué
- [x] Format Parquet
- [x] Partitionnement (date/age_group)

### ✅ Bonus
- [x] Docker Compose (déploiement)
- [x] Streamlit (visualisation)
- [x] Airflow (orchestration - optionnel)

---

## 🐛 Troubleshooting

### Kafka ne démarre pas
```bash
docker-compose restart zookeeper kafka
docker-compose logs kafka
```

### HDFS inaccessible
```bash
docker exec namenode hdfs dfsadmin -safemode leave
```

### Spark job échoue
```bash
# Vérifier les logs
docker logs spark-master
docker logs spark-worker
```

### Tables Hive vides
```bash
# Recharger les partitions
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 \
  -e "MSCK REPAIR TABLE nutrition_db.nutrition_events;"
```

---

## 📚 Documentation Complète

- **Rapport technique** : [docs/rapport.md](docs/rapport.pdf)
- **Présentation** : [docs/presentation.pptx](docs/presentation.pptx)
- **Architecture** : [docs/architecture.png](docs/architecture.png)

---