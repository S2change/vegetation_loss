"""
mixed_model.py

Example: fit a cumulative-link mixed model (CLMM) to predict fire intensity
(ordinal, values 1/2/3) as a function of structural and topography variables,
with 'fire' as a random-effect grouping variable (repeated plots/pixels
within the same fire are not independent).

Because a well-tested ordinal mixed-model implementation isn't readily
available in Python, this calls R's `ordinal::clmm()` from Python via rpy2.
`clmm` fits a cumulative logit (proportional-odds) mixed model, which is the
standard choice for an ordered categorical response like fire intensity.

Expected input data (one row per plot/pixel), long format:
    fire_id             : str/int  — which fire the observation belongs to (random-effect group)
    intensity           : int      — ordinal fire intensity, one of {1, 2, 3}
    canopy_height        : float    — structural variable (m)
    canopy_shape_index    : float    — structural variable (unitless)
    slope                : float    — topography variable (degrees)
    aspect               : float    — topography variable (degrees, 0-360)
    elevation             : float    — topography variable (m)
Swap in your own predictors by editing STRUCTURAL_VARS / TOPO_VARS below and
adjusting load_data()/make_synthetic_data() accordingly.

Requirements:
    Python: pip install rpy2 pandas numpy
    R:      install.packages("ordinal")   (run once, inside R)

Run:
    python mixed_model.py                  # fits on synthetic demo data
    python mixed_model.py --csv path.csv   # fits on your own data
"""

import argparse

import numpy as np
import pandas as pd

try:
    import rpy2.robjects as ro
    from rpy2.robjects import Formula, pandas2ri
    from rpy2.robjects.conversion import localconverter
    from rpy2.robjects.packages import PackageNotInstalledError, importr
except ImportError as exc:
    raise ImportError(
        "This script calls R's 'ordinal' package via rpy2. "
        "Install it with: pip install rpy2"
    ) from exc

# ── Variables ────────────────────────────────────────────────────────────────
GROUP_VAR = "fire_id"
RESPONSE_VAR = "intensity"
STRUCTURAL_VARS = ["canopy_height", "canopy_shape_index"]
TOPO_VARS = ["slope", "aspect", "elevation"]


def make_synthetic_data(n_fires=10, n_per_fire=60, seed=42):
    """Generate a demo dataset with the expected schema, so the script runs
    standalone. Replace with load_data() for real data."""
    rng = np.random.default_rng(seed)
    fire_effects = rng.normal(0, 0.6, size=n_fires)  # per-fire random intercept

    rows = []
    for fi in range(n_fires):
        n = n_per_fire
        canopy_height = rng.normal(12, 4, n).clip(0)
        canopy_shape_index = rng.uniform(1, 3, n)
        slope = rng.uniform(0, 45, n)
        aspect = rng.uniform(0, 360, n)
        elevation = rng.normal(400, 150, n).clip(0)

        # South-facing slopes (northern hemisphere) run drier -> more intense fire.
        aspect_south = np.cos(np.radians(aspect - 180))

        # Latent linear predictor + logistic noise (matches the cumulative
        # logit link used by clmm below), then cut into 3 ordered classes.
        eta = (
            -0.05 * canopy_height
            + 0.35 * canopy_shape_index
            + 0.06 * slope
            + 0.80 * aspect_south
            + 0.002 * elevation
            + fire_effects[fi]
            + rng.logistic(0, 1, n)
        )
        cuts = np.quantile(eta, [1 / 3, 2 / 3])
        intensity = np.digitize(eta, cuts) + 1  # -> {1, 2, 3}

        for i in range(n):
            rows.append({
                GROUP_VAR: f"fire_{fi + 1:02d}",
                RESPONSE_VAR: int(intensity[i]),
                "canopy_height": canopy_height[i],
                "canopy_shape_index": canopy_shape_index[i],
                "slope": slope[i],
                "aspect": aspect[i],
                "elevation": elevation[i],
            })
    return pd.DataFrame(rows)


def load_data(csv_path):
    """Load real data. Expects the columns listed in the module docstring."""
    df = pd.read_csv(csv_path)
    required = [GROUP_VAR, RESPONSE_VAR] + STRUCTURAL_VARS + TOPO_VARS
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"CSV is missing required column(s): {missing}")
    return df


def fit_clmm(df):
    """Fit intensity ~ structural + topo + (1 | fire_id) with ordinal::clmm,
    plus a random-intercept-only null model for the likelihood-ratio test in
    summarize().

    Returns (fit, null_fit): the two fitted R model objects (rpy2 objects).
    """
    try:
        ordinal = importr("ordinal")
    except PackageNotInstalledError as exc:
        raise RuntimeError(
            "R package 'ordinal' is not installed. In an R console, run: "
            "install.packages('ordinal')"
        ) from exc

    with localconverter(ro.default_converter + pandas2ri.converter):
        ro.globalenv["df"] = ro.conversion.py2rpy(df)

    # Ordinal response, grouping variable as a factor.
    ro.r(f'df${RESPONSE_VAR} <- factor(df${RESPONSE_VAR}, levels = c(1, 2, 3), ordered = TRUE)')
    ro.r(f'df${GROUP_VAR} <- factor(df${GROUP_VAR})')
    r_df = ro.globalenv["df"]  # fetch after the in-place mutations above

    fixed_terms = " + ".join(STRUCTURAL_VARS + TOPO_VARS)
    formula = Formula(f"{RESPONSE_VAR} ~ {fixed_terms} + (1 | {GROUP_VAR})")
    null_formula = Formula(f"{RESPONSE_VAR} ~ (1 | {GROUP_VAR})")

    fit = ordinal.clmm(formula, data=r_df, link="logit")
    null_fit = ordinal.clmm(null_formula, data=r_df, link="logit")
    return fit, null_fit


def summarize(fit, null_fit):
    """Print the R summary, odds ratios for fixed effects, the fire-to-fire
    (random-effect) variance component, and a likelihood-ratio test of the
    fixed effects as a group (fit vs. null_fit)."""
    summary = ro.r["summary"]
    coef = ro.r["coef"]
    exp = ro.r["exp"]
    var_corr = ro.r["VarCorr"]
    anova = ro.r["anova"]

    print(summary(fit))

    print("\nOdds ratios (exp(coef)) for fixed effects:")
    print(exp(coef(fit)))

    print("\nRandom-effect variance (fire-to-fire spread in baseline intensity):")
    print(var_corr(fit))

    print("\nLikelihood-ratio test (fixed effects vs. null model):")
    print(anova(null_fit, fit))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--csv", default=None,
        help="Path to a CSV with columns: fire_id, intensity, "
             f"{', '.join(STRUCTURAL_VARS + TOPO_VARS)}. "
             "If omitted, a synthetic demo dataset is used.",
    )
    args = parser.parse_args()

    if args.csv:
        df = load_data(args.csv)
    else:
        print("No --csv given: fitting on synthetic demo data.\n")
        df = make_synthetic_data()

    fit, null_fit = fit_clmm(df)
    summarize(fit, null_fit)


if __name__ == "__main__":
    main()
