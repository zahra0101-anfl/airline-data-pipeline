"""Backend implementations.

Each backend trains a model using the same *feature table* produced by yno_ml.features.

- sklearn: local Pandas + scikit-learn + XGBoost
- dask: distributed training (optional deps)
- spark: Spark MLlib (optional deps)
"""

from __future__ import annotations
