"""Meta de tempo de ponta a ponta para solicitações normais."""
from datetime import datetime, timedelta, timezone


SLO_TARGET = 0.95
SLO_DEADLINE_SECONDS = 10
SLO_WINDOW_SECONDS = 300


def measure_slo(store, *, now=None):
    """Avalia cinco minutos de chegadas cujo prazo já venceu, inclusive as que ainda esperam."""
    now = datetime.now(timezone.utc) if now is None else now
    end = now - timedelta(seconds=SLO_DEADLINE_SECONDS)
    start = end - timedelta(seconds=SLO_WINDOW_SECONDS)
    timely_completion = {"$and": [
        {"$eq": ["$status", "concluida"]},
        {"$gte": ["$updated_at", "$created_at"]},
        {"$lte": ["$updated_at", {"$add": ["$created_at", SLO_DEADLINE_SECONDS * 1000]}]},
    ]}
    # O primeiro estágio usa o índice existente em created_at. Os documentos de
    # uma solicitação concluída conservam o instante da conclusão em updated_at.
    pipeline = [
        {"$match": {"scenario": "normal", "created_at": {"$gt": start, "$lte": end}}},
        {"$group": {"_id": None, "eligible": {"$sum": 1},
                    "good": {"$sum": {"$cond": [timely_completion, 1, 0]}}}},
    ]
    with store.telemetry.db_operation("slo_snapshot"):
        row = next(iter(store.collection.aggregate(pipeline)), {"eligible": 0, "good": 0})
    eligible, good = row["eligible"], row["good"]
    return {
        "target": SLO_TARGET, "threshold_seconds": SLO_DEADLINE_SECONDS,
        "window_seconds": SLO_WINDOW_SECONDS, "eligible": eligible, "good": good,
        "missed": eligible - good, "ratio": good / eligible if eligible else None,
        "evaluated_at": now.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }
