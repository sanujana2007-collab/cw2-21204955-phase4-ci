import json
import logging
import math

import azure.functions as func


app = func.FunctionApp()
COMPONENT = "cw2_phase2_3"
LOW_SATISFACTION_THRESHOLD = 0


def emit(level: int, event: str, **fields) -> None:
    record = {"component": COMPONENT, "event": event, **fields}
    logging.log(level, json.dumps(record, ensure_ascii=False, allow_nan=False))


@app.function_name(name="ValidateShoppingWindows")
@app.blob_trigger(
    arg_name="window_blob",
    path="streaming-sink/{name}",
    connection="StreamingSinkStorage",
    source="EventGrid",
)
def validate_shopping_windows(window_blob: func.InputStream) -> None:
    blob_name = window_blob.name
    try:
        text = window_blob.read().decode("utf-8-sig")
    except UnicodeDecodeError:
        emit(logging.WARNING, "BlobRejected", blob=blob_name, reason="invalid UTF-8")
        return

    validated = rejected = alerts = 0
    for line_number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue

        try:
            window = json.loads(line)
            value = window.get("AvgMetricValue") if isinstance(window, dict) else None
            if type(value) not in (int, float) or (
                isinstance(value, float) and not math.isfinite(value)
            ):
                raise ValueError("AvgMetricValue must be a finite number")
        except ValueError as error:
            rejected += 1
            emit(
                logging.WARNING, "WindowRejected", blob=blob_name,
                line=line_number, reason=str(error),
            )
            continue

        validated += 1
        alert = value < LOW_SATISFACTION_THRESHOLD
        alerts += int(alert)
        category = window.get("category")
        window_end = window.get("WindowEndUtc")
        emit(
            logging.WARNING if alert else logging.INFO,
            "LowSatisfactionAlert" if alert else "WindowValidated",
            blob=blob_name,
            line=line_number,
            category=category if isinstance(category, str) else None,
            windowEndUtc=window_end if isinstance(window_end, str) else None,
            avgMetricValue=value,
            threshold=LOW_SATISFACTION_THRESHOLD,
            thresholdScope="coursework",
        )

    emit(
        logging.INFO, "BlobProcessed", blob=blob_name,
        validated=validated, alerts=alerts, rejected=rejected,
    )
