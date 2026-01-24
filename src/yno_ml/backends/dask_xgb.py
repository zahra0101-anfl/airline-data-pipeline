from __future__ import annotations

from dataclasses import asdict
from pathlib import Path
from typing import Any

import json
import time

import joblib
import numpy as np
import pandas as pd

from ..data import CsvSource, load_aggregated_csv
from ..features import FeatureConfig, FEATURE_COLUMNS_V2, build_training_frame
from ..multi_train import MultiTrainConfig
from ..metrics import score_metrics, threshold_metrics
from ..split import temporal_split_masks
from ..thresholds import choose_cutoff_for_min_missed


def _require_dask() -> tuple[Any, Any, Any]:
    try:
        import dask  # noqa: F401
        from dask.distributed import Client  # type: ignore
        from xgboost.dask import DaskXGBClassifier  # type: ignore

        return Client, DaskXGBClassifier, None
    except Exception as e:  # pragma: no cover
        raise RuntimeError(
            "Dask backend requires optional deps. Install: pip install -r requirements-optional.txt"
        ) from e


def train_from_csv_dask(*, data_path: str, cfg: MultiTrainConfig) -> dict[str, Any]:
    Client, DaskXGBClassifier, _ = _require_dask()

    # Local client by default (works on one machine; can be pointed to a scheduler later)
    client = Client(processes=False)
    try:
        df_raw = load_aggregated_csv(CsvSource(path=data_path))

        # Build the same leak-free feature table as sklearn backend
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

        X_train, y_train = X.loc[train_mask, FEATURE_COLUMNS_V2], y.loc[train_mask]
        X_val, y_val = X.loc[val_mask, FEATURE_COLUMNS_V2], y.loc[val_mask]
        X_test, y_test = X.loc[test_mask, FEATURE_COLUMNS_V2], y.loc[test_mask]

        # Dask expects arrays/dataframes; convert splits to Dask DataFrames
        import dask.dataframe as dd  # type: ignore

        X_train_dd = dd.from_pandas(X_train, npartitions=8)
        y_train_dd = dd.from_pandas(y_train, npartitions=8)

        model = DaskXGBClassifier(
            n_estimators=600,
            max_depth=5,
            learning_rate=0.05,
            subsample=0.9,
            colsample_bytree=0.9,
            reg_lambda=1.0,
            random_state=42,
            eval_metric="logloss",
        )

        model.client = client
        t0 = time.time()
        model.fit(X_train_dd, y_train_dd)
        train_seconds = float(time.time() - t0)

        proba_val = model.predict_proba(dd.from_pandas(X_val, npartitions=4)).compute().to_numpy()[:, 1]
        proba_test = model.predict_proba(dd.from_pandas(X_test, npartitions=4)).compute().to_numpy()[:, 1]

        base_val = score_metrics(y_val.to_numpy(dtype=int), proba_val)
        base_test = score_metrics(y_test.to_numpy(dtype=int), proba_test)

        cutoff_policy = choose_cutoff_for_min_missed(
            y_val.to_numpy(dtype=int),
            proba_val,
            min_recall=float(cfg.min_recall),
        )
        thr = float(cutoff_policy["thr"])
        test_thr = threshold_metrics(y_test.to_numpy(dtype=int), proba_test, thr)

        return {
            "backend": "dask",
            "feature_columns": FEATURE_COLUMNS_V2,
            "model": model,
            "encoders": {"carrier": le_carrier, "airport": le_airport},
            "splits": {"train": int(train_mask.sum()), "val": int(val_mask.sum()), "test": int(test_mask.sum())},
            "metrics": {"val": base_val, "test": base_test, "train_seconds": train_seconds},
            "cutoff": {**cutoff_policy, "test_at_cutoff": test_thr.__dict__},
            "train_config": asdict(cfg),
            "data": data_path,
        }
    finally:
        client.close()


def save_run_dask(*, result: dict[str, Any], out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)

    # Save model (xgboost.dask supports get_booster)
    model = result["model"]
    booster = model.get_booster()
    booster_path = out_dir / "xgb_booster.json"
    booster.save_model(str(booster_path))

    joblib.dump(result["encoders"]["carrier"], out_dir / "label_encoder_carrier.pkl")
    joblib.dump(result["encoders"]["airport"], out_dir / "label_encoder_airport.pkl")

    metrics_out = {
        "run_id": out_dir.name,
        "backend": "dask",
        "data": result.get("data"),
        "train_config": result.get("train_config"),
        "splits": result.get("splits"),
        "metrics": result.get("metrics"),
        "cutoff": result.get("cutoff"),
        "artifacts": {
            "xgb_booster": str(booster_path),
            "le_carrier": str(out_dir / "label_encoder_carrier.pkl"),
            "le_airport": str(out_dir / "label_encoder_airport.pkl"),
        },
    }
    (out_dir / "metrics.json").write_text(json.dumps(metrics_out, indent=2), encoding="utf-8")
