"""dbt Project Configuration and Model Guardrail Tests."""

from __future__ import annotations

from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = REPO_ROOT / "dbt-transformations"


def test_dbt_project_configuration():
    """Verify dbt_project.yml and profiles.yml parse correctly."""
    project_file = DBT_DIR / "dbt_project.yml"
    profiles_file = DBT_DIR / "profiles.yml"
    assert project_file.exists(), "dbt_project.yml not found"
    assert profiles_file.exists(), "profiles.yml not found"

    with project_file.open("r", encoding="utf-8") as f:
        project_config = yaml.safe_load(f)

    assert project_config["name"] == "btc_market_analytics"
    assert project_config["profile"] == "btc_market_analytics"

    with profiles_file.open("r", encoding="utf-8") as f:
        profiles_config = yaml.safe_load(f)

    assert "btc_market_analytics" in profiles_config
    profile = profiles_config["btc_market_analytics"]
    assert profile["target"] == "dev"
    assert profile["outputs"]["dev"]["type"] == "trino"
    assert profile["outputs"]["prod"]["type"] == "trino"
    assert (
        "fct_btc_klines_1s"
        not in project_config["models"]["btc_market_analytics"]["marts"]
    )


def test_dbt_model_naming_and_guardrails():
    """Verify dbt models follow medallion prefixes, incremental materialization, and 64-bit decimal precision."""
    staging_models = list((DBT_DIR / "models" / "staging").glob("*.sql"))
    marts_models = list((DBT_DIR / "models" / "marts").glob("*.sql"))

    assert len(staging_models) > 0, "No staging models found"
    assert len(marts_models) > 0, "No marts models found"

    for model in staging_models:
        assert model.name.startswith(
            "stg_"
        ), f"Staging model {model.name} must start with 'stg_'"

    for model in marts_models:
        assert model.name.startswith("dim_") or model.name.startswith(
            "fct_"
        ), f"Marts model {model.name} must start with 'dim_' or 'fct_'"

    fact_model = DBT_DIR / "models" / "marts" / "fct_btc_klines_1s.sql"
    content = fact_model.read_text(encoding="utf-8").lower()
    assert (
        "decimal(18, 8)" in content
    ), "Fact model fct_btc_klines_1s must enforce DECIMAL(18, 8) precision"
    assert (
        "materialized='incremental'" in content
    ), "Fact model fct_btc_klines_1s must use incremental materialization"
    assert (
        "unique_key='fact_key'" in content
    ), "Fact model fct_btc_klines_1s must define fact_key as unique_key"
    assert (
        "is_incremental()" in content
    ), "Fact model fct_btc_klines_1s must support incremental lookback logic"
    assert (
        "date_parse(cast(max(fact_key) as varchar), '%y%m%d%h%i%s')" in content
    ), "Fact model fct_btc_klines_1s must derive watermark from fact_key"
    assert (
        "partition by window_day" in content
    ), "Fact model fct_btc_klines_1s must parallelize window functions by window_day"


def test_dbt_semantic_layer_configuration():
    """Verify semantic models and metrics YAML configurations parse and enforce required contracts."""
    semantic_file = DBT_DIR / "models" / "marts" / "semantic_models.yml"
    metrics_file = DBT_DIR / "models" / "marts" / "metrics.yml"

    assert semantic_file.exists(), "semantic_models.yml not found"
    assert metrics_file.exists(), "metrics.yml not found"

    with semantic_file.open("r", encoding="utf-8") as f:
        semantic_config = yaml.safe_load(f)

    with metrics_file.open("r", encoding="utf-8") as f:
        metrics_config = yaml.safe_load(f)

    assert "semantic_models" in semantic_config
    assert len(semantic_config["semantic_models"]) >= 6

    semantic_models_by_name = {
        sm["name"]: sm for sm in semantic_config["semantic_models"]
    }
    assert "btc_klines_1s" in semantic_models_by_name
    assert (
        semantic_models_by_name["btc_klines_1s"]["defaults"]["agg_time_dimension"]
        == "candle_time"
    )
    assert "dim_date" in semantic_models_by_name
    assert "dim_date_cairo" in semantic_models_by_name
    assert "dim_time" in semantic_models_by_name
    assert "dim_time_cairo" in semantic_models_by_name
    assert "dim_market_regime" in semantic_models_by_name

    assert "metrics" in metrics_config
    assert len(metrics_config["metrics"]) >= 16
    metric_names = {m["name"] for m in metrics_config["metrics"]}
    assert "net_taker_volume_flow_btc" in metric_names
    assert "net_taker_volume_flow_usd" in metric_names
    assert "period_price_range" in metric_names
    assert "taker_buy_volume_btc" in metric_names
    assert "taker_sell_volume_btc" in metric_names
    assert "taker_buy_volume_usd" in metric_names
    assert "taker_sell_volume_usd" in metric_names
    assert "average_order_imbalance" in metric_names
