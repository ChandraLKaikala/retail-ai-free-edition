"""Bounded calibration and global sensitivity reports for the synthetic model."""

import math


def calibration_report(labels, probabilities, *, bins=10):
    labels, probabilities = list(labels), list(probabilities)
    if (not labels or len(labels) != len(probabilities) or len(labels) > 4000
            or type(bins) is not int or not 2 <= bins <= 20):
        raise ValueError("Calibration report requires 1..4000 aligned rows and 2..20 bins")
    if any(value not in (0, 1) for value in labels):
        raise ValueError("Calibration labels must be binary")
    if any(not math.isfinite(value) or not 0 <= value <= 1 for value in probabilities):
        raise ValueError("Calibration probabilities must be finite and within [0,1]")
    groups = [[] for _ in range(bins)]
    for label, probability in zip(labels, probabilities):
        groups[min(int(probability * bins), bins - 1)].append((int(label), float(probability)))
    reliability = []
    for index, values in enumerate(groups):
        if values:
            reliability.append({"lower":index / bins,"upper":(index + 1) / bins,
                                "count":len(values),
                                "mean_probability":sum(p for _, p in values) / len(values),
                                "observed_rate":sum(y for y, _ in values) / len(values)})
    prevalence = sum(labels) / len(labels)
    baseline = prevalence * (1 - prevalence)
    brier = sum((p - y) ** 2 for y, p in zip(labels, probabilities)) / len(labels)
    return {"sample_size":len(labels),"brier_score":brier,
            "prevalence_brier_score":baseline,
            "brier_skill":None if baseline == 0 else 1 - brier / baseline,
            "expected_calibration_error":sum(
                row["count"] * abs(row["mean_probability"] - row["observed_rate"])
                for row in reliability) / len(labels),
            "reliability_bins":reliability}


def fit_sigmoid_calibration(model, features, labels):
    """Fit only on the temporal validation window; callers keep gate/final held out."""
    from sklearn.calibration import CalibratedClassifierCV
    from sklearn.metrics import brier_score_loss

    if not 2 <= len(features) <= 4000 or set(labels) != {0, 1}:
        raise ValueError("Sigmoid calibration requires a bounded, two-class validation set")
    try:
        from sklearn.frozen import FrozenEstimator
    except ImportError:  # Databricks environments with scikit-learn < 1.6.
        candidate = CalibratedClassifierCV(model, method="sigmoid", cv="prefit")
    else:
        candidate = CalibratedClassifierCV(FrozenEstimator(model), method="sigmoid")
    candidate.fit(features, labels)
    before = float(brier_score_loss(labels, model.predict_proba(features)[:, 1]))
    after = float(brier_score_loss(labels, candidate.predict_proba(features)[:, 1]))
    if not all(math.isfinite(value) and 0 <= value <= 1 for value in (before, after)):
        raise ValueError("Calibration produced invalid validation metrics")
    use_calibrated = after < before
    return candidate if use_calibrated else model, {
        "method":"sigmoid" if use_calibrated else "uncalibrated_incumbent_fit",
        "selection_window":"validation_only","validation_rows":len(features),
        "uncalibrated_brier":before,"sigmoid_brier":after,
        "selected_sigmoid":use_calibrated,
    }


def permutation_report(model, features, labels):
    """At most 1000 reporting rows, 20 features and three permutations per feature."""
    from sklearn.inspection import permutation_importance

    if not 1 <= len(features) <= 4000 or not 1 <= len(features.columns) <= 20:
        raise ValueError("Permutation report exceeds the reviewed row/feature bounds")
    sample = features.iloc[:1000]
    observed = labels.iloc[:1000] if hasattr(labels, "iloc") else list(labels)[:1000]
    result = permutation_importance(model,sample,observed,scoring="neg_brier_score",
                                    n_repeats=3,random_state=42,n_jobs=1)
    return {"method":"permutation_increase_in_brier","sample_size":len(sample),"repeats":3,
            "interpretation":"Global model sensitivity on the final holdout; not causal or individual explanations.",
            "features":[{"feature":str(name),"mean":float(mean),"std":float(std)}
                        for name,mean,std in zip(sample.columns,result.importances_mean,result.importances_std)]}
