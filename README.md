# Airline Delay Prediction  Pipeline ML (3 backends)

Pipeline quotidien d'entraînement et alerting pour anticiper les retards aériens.

**Objectif final:**
- Entraînement quotidien sur données agrégées (CSV maintenant, MongoDB plus tard)
- 3 implémentations: **Scikit-learn**, **Dask**, **Spark MLlib**
- Système d'alertes automatiques (CSV + webhook optionnel)

## Structure

```text
yno-ml/
 data/                 # Dataset CSV
 models/runs/          # Runs versionnés (YYYYMMDD_HHMMSS_{backend})
 src/yno_ml/           # Package Python
    backends/         # sklearn, dask, spark
    train.py          # Training sklearn
    alerting.py       # Scoring + alertes
    ...               # features, metrics, split, notify
 scripts/              # CLIs (train.py, alert.py)
 reports/              # Alertes CSV
 docs/                 # Documentation
 requirements*.txt     # Dépendances
```

## Installation

```bash
python -m venv venv
.\venv\Scripts\activate
pip install -r requirements.txt
```

## Entraînement

**Scikit-learn** (par défaut):
```bash
.\venv\Scripts\python.exe scripts\train.py --backend sklearn
```

**Dask** (distribué):
```bash
pip install -r requirements-optional.txt
.\venv\Scripts\python.exe scripts\train.py --backend dask
```

**Spark MLlib**:
```bash
pip install -r requirements-optional.txt
.\venv\Scripts\python.exe scripts\train.py --backend spark
```

 Crée `models/runs/YYYYMMDD_HHMMSS_{backend}/` avec `metrics.json`, modèle et encodeurs.

## Alerting

**Générer alertes CSV:**
```bash
.\venv\Scripts\python.exe scripts\alert.py --year 2024 --month 7 --cutoff 0.17
```

**Avec webhook (optionnel):**
```bash
pip install -r requirements-optional.txt
.\venv\Scripts\python.exe scripts\alert.py --year 2024 --month 7 --cutoff 0.17 --webhook-url https://...
```

 Sortie: `reports/alerts_latest.csv`

## Comparer les backends

```bash
.\venv\Scripts\python.exe -m yno_ml compare --backends sklearn,dask,spark
```

 Sortie: `reports/backend_comparison.csv`

## Définitions

- **delay_rate** = `arr_del15 / arr_flights`
- **Seuil label** (target): `delay_rate > 0.20`  risque élevé
- **Cutoff** (décision): seuil de probabilité pour alerter
  - Bas (ex: 0.10)  moins de retards ratés, plus d'alertes
  - Haut (ex: 0.30)  moins d'alertes, plus de retards ratés



