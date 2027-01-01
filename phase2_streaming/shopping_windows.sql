SELECT
    category,
    System.Timestamp() AS WindowEndUtc,
    COUNT(*) AS EventVolume,
    AVG(metric_value) AS AvgMetricValue,
    MAX(latency_ms) AS MaxLatencyMs
INTO [ShoppingWindows]
FROM [ShoppingEvents] TIMESTAMP BY event_timestamp
GROUP BY category, TumblingWindow(second, 10);
