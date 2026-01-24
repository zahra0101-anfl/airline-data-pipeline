from __future__ import annotations

from dataclasses import asdict
from pathlib import Path
from typing import Any

import json
import joblib
import pandas as pd

from ..data import CsvSource, load_aggregated_csv
from ..features import FeatureConfig, FEATURE_COLUMNS_V2, build_training_frame
from ..multi_train import MultiTrainConfig
from ..metrics import score_metrics, threshold_metrics
from ..split import temporal_split_masks
from ..thresholds import choose_cutoff_for_min_missed


def _require_spark() -> Any:
    try:
        from pyspark.sql import SparkSession  # type: ignore

        return SparkSession
    except Exception as e:  # pragma: no cover
        raise RuntimeError(
            "Spark backend requires pyspark. Install: pip install -r requirements-optional.txt"
        ) from e


def train_from_csv_spark(*, data_path: str, cfg: MultiTrainConfig) -> dict[str, Any]:
    SparkSession = _require_spark()

    # Build features in Pandas (same as sklearn) then train with Spark MLlib
    df_raw = load_aggregated_csv(CsvSource(path=data_path))

    from sklearn.preprocessing import LabelEncoder

    le_airport = LabelEncoder().fit(df_raw["airport"].astype(str))
    le_carrier = LabelEncoder().fit(df_raw["carrier"].astype(str))

    feat_cfg = FeatureConfig(target_threshold=float(cfg.target_threshold))
    X, y = build_training_frame(df_raw, le_carrier=le_carrier, le_airport=le_airport, cfg=feat_cfg)

    train_mask, val_mask, test_mask = temporal_split_masks(
        year=X["year"],
        month=X["month"],
        train_frac=0.70,
        val_frac=0.20,
        test_frac=0.10,
    )

    # Prepare Spark session
    spark = (
        SparkSession.builder.appName("yno_ml_spark_train")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate()
    )

    try:
        pdf_all = X[FEATURE_COLUMNS_V2].copy()
        pdf_all["label"] = y.astype(int)
        pdf_all["split"] = "train"
        pdf_all.loc[val_mask, "split"] = "val"
        pdf_all.loc[test_mask, "split"] = "test"

        sdf_all = spark.createDataFrame(pdf_all)
        sdf_train = sdf_all.filter("split = 'train'").drop("split")
        sdf_val = sdf_all.filter("split = 'val'").drop("split")
        sdf_test = sdf_all.filter("split = 'test'").drop("split")

        from pyspark.ml.feature import VectorAssembler  # type: ignore
        from pyspark.ml.classification import GBTClassifier  # type: ignore
        from pyspark.ml import Pipeline  # type: ignore

        assembler = VectorAssembler(inputCols=FEATURE_COLUMNS_V2, outputCol="features")
        clf = GBTClassifier(
            featuresCol="features",
            labelCol="label",
            maxIter=120,
            maxDepth=5,
            stepSize=0.05,
            subsamplingRate=0.9,
            seed=42,
        )
        pipe = Pipeline(stages=[assembler, clf])

        model = pipe.fit(sdf_train)

        # Evaluate on val/test
        from pyspark.sql.functions import col  # type: ignore

        val_scored = model.transform(sdf_val).select(col("label").alias("y"), col("probability").getItem(1).alias("p"))
        test_scored = model.transform(sdf_test).select(col("label").alias("y"), col("probability").getItem(1).alias("p"))

        val_pdf = val_scored.toPandas()
        test_pdf = test_scored.toPandas()

        y_val = val_pdf["y"].to_numpy(dtype=int)
        p_val = val_pdf["p"].to_numpy(dtype=float)
        y_test = test_pdf["y"].to_numpy(dtype=int)
        p_test = test_pdf["p"].to_numpy(dtype=float)

        base_val = score_metrics(y_val, p_val)
        base_test = score_metrics(y_test, p_test)

        cutoff_policy = choose_cutoff_for_min_missed(y_val, p_val, min_recall=float(cfg.min_recall))
        thr = float(cutoff_policy["thr"])
        test_thr = threshold_metrics(y_test, p_test, thr)

        return {
            "backend": "spark",
            "feature_columns": FEATURE_COLUMNS_V2,
            "model": model,
            "encoders": {"carrier": le_carrier, "airport": le_airport},
            "splits": {"train": int(train_mask.sum()), "val": int(val_mask.sum()), "test": int(test_mask.sum())},
            "metrics": {"val": base_val, "test": base_test},
            "cutoff": {**cutoff_policy, "test_at_cutoff": test_thr.__dict__},
            "train_config": asdict(cfg),
            "data": data_path,
        }
    finally:
        spark.stop()


def save_run_spark(*, result: dict[str, Any], out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)

    # Spark MLlib model is a directory
    model_dir = out_dir / "spark_pipeline_model"
    result["model"].write().overwrite().save(str(model_dir))

    joblib.dump(result["encoders"]["carrier"], out_dir / "label_encoder_carrier.pkl")
    joblib.dump(result["encoders"]["airport"], out_dir / "label_encoder_airport.pkl")

    metrics_out = {
        "run_id": out_dir.name,
        "backend": "spark",
        "data": result.get("data"),
        "train_config": result.get("train_config"),
        "splits": result.get("splits"),
        "metrics": result.get("metrics"),
        "cutoff": result.get("cutoff"),
        "artifacts": {
            "spark_pipeline_model": str(model_dir),
            "le_carrier": str(out_dir / "label_encoder_carrier.pkl"),
            "le_airport": str(out_dir / "label_encoder_airport.pkl"),
        },
    }
    (out_dir / "metrics.json").write_text(json.dumps(metrics_out, indent=2), encoding="utf-8")
