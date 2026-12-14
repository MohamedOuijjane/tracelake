from datetime import datetime, timedelta

from jobs.predict_red_metrics import (
    backtest,
    build_pipeline,
    latest_features,
    predict_next,
    training_frame,
)


def test_next_minute_prediction_uses_lagged_history(spark):
    start = datetime(2026, 12, 1, 12, 0)
    rows = [("orders", start + timedelta(minutes=index), float(index + 1)) for index in range(30)]
    red = spark.createDataFrame(rows, ["service", "minute", "p95_ms"])

    training = training_frame(red, "p95_ms", lags=3)
    assert training.count() == 27

    model = build_pipeline(lags=3).fit(training)
    features = latest_features(red, "p95_ms", lags=3)
    result = predict_next(model, features, "p95_ms", training.count()).collect()

    assert len(result) == 1
    assert result[0].service == "orders"
    assert result[0].forecast_minute == start + timedelta(minutes=30)
    assert result[0].metric == "p95_ms"
    assert result[0].predicted_value > 29.0
    assert result[0].training_samples == 27


def test_backtest_reports_regression_metrics(spark):
    start = datetime(2026, 12, 1, 12, 0)
    rows = [("orders", start + timedelta(minutes=index), float(index + 1)) for index in range(30)]
    red = spark.createDataFrame(rows, ["service", "minute", "p95_ms"])

    metrics = backtest(red, ["p95_ms"], lags=3, min_samples=20, test_minutes=5).collect()

    assert len(metrics) == 1
    assert metrics[0].test_samples == 5
    assert metrics[0].mae >= 0
    assert metrics[0].rmse >= metrics[0].mae
    assert metrics[0].r2 > 0.9
    assert metrics[0].mape < 0.1
