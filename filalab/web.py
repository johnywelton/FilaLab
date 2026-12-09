from time import monotonic
from uuid import UUID, uuid4

from flask import Flask, Response, g, jsonify, render_template, request
from prometheus_client import CONTENT_TYPE_LATEST
from pymongo.errors import PyMongoError
from werkzeug.exceptions import HTTPException

from .incidents import register_incidents
from .storage import CATEGORIES, SCENARIOS, STATUSES, Conflict
from .telemetry import mongo_failure_reason
from .tracing import register_http_tracing


MONGO_OPERATIONS_BY_ENDPOINT = {
    "summary": "summary", "tickets": "list_recent", "create": "create",
    "detail": "get", "retry": "retry",
    "incident_status": "incident_status", "incident_start": "incident_start", "incident_cancel": "incident_cancel",
}


def valid_uuid(value):
    try:
        return isinstance(value, str) and str(UUID(value)) == value.lower()
    except ValueError:
        return False


def create_app(store, telemetry, draining=None, initialized=None, unavailable_diagnostic=None):
    app = Flask(__name__)
    app.config["MAX_CONTENT_LENGTH"] = 4096
    register_http_tracing(app, telemetry.tracing)
    register_incidents(app, store, telemetry)

    def unavailable():
        if unavailable_diagnostic is not None:
            return unavailable_diagnostic()
        if draining is not None and draining.is_set():
            return {"reason": "app_draining"}
        if initialized is not None and not initialized.is_set():
            return {"reason": "app_starting"}
        return None

    def error(message, status):
        return jsonify(error=message, request_id=g.request_id), status

    @app.before_request
    def begin_request():
        incoming_id = request.headers.get("X-Request-ID")
        g.request_id = incoming_id if valid_uuid(incoming_id) else str(uuid4())
        g.started_at = monotonic()
        if request.path.startswith("/api/"):
            cause = unavailable()
            if cause is not None:
                g.failure_fields = dict(cause)
                if cause.get("dependency") == "mongodb":
                    g.failure_fields["failure_source"] = "monitor"
                return error("A fila está temporariamente indisponível. Tente novamente em instantes.", 503)

    @app.after_request
    def end_request(response):
        response.headers["X-Request-ID"] = g.request_id
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "same-origin"
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; "
            "connect-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"
        )
        if request.endpoint != "static":
            response.headers["Cache-Control"] = "no-store"
        if request.endpoint not in {"static", "live", "ready", "metrics"}:
            route = request.url_rule.rule if request.url_rule else "other"
            seconds = monotonic() - g.started_at
            telemetry.http(request.method, route, response.status_code, seconds)
            level = "error" if response.status_code >= 500 else "warning" if response.status_code >= 400 else "info"
            telemetry.event(level, "http.request", request_id=g.request_id, method=request.method,
                            route=route, status_code=response.status_code, duration_ms=seconds * 1000,
                            **getattr(g, "failure_fields", {}))
        return response

    @app.get("/")
    def home():
        return render_template("index.html")

    @app.get("/health/live")
    def live():
        return jsonify(status="live")

    @app.get("/health/ready")
    def ready():
        if unavailable() is not None:
            return jsonify(status="not_ready"), 503
        try:
            up = store.ping()
        except PyMongoError:
            up = False
        return jsonify(status="ready" if up else "not_ready"), 200 if up else 503

    @app.get("/metrics")
    def metrics():
        return Response(telemetry.render(), content_type=CONTENT_TYPE_LATEST)

    @app.get("/api/resumo")
    def summary():
        return jsonify(store.summary())

    @app.get("/api/laboratorio/slo")
    def slo():
        sample = telemetry.latest_slo
        if sample is None:
            return error("A amostra do SLO ainda está indisponível.", 503)
        return jsonify(sample)

    @app.get("/api/solicitacoes")
    def tickets():
        status = request.args.get("status")
        if status is not None and status not in STATUSES:
            return error("Selecione uma situação válida.", 400)
        return jsonify(items=store.list_recent(status=status))

    @app.post("/api/solicitacoes")
    def create():
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or set(body) != {"category", "scenario"}:
            return error("Informe a categoria e o cenário da solicitação.", 400)
        if body["category"] not in CATEGORIES or body["scenario"] not in SCENARIOS:
            return error("Selecione uma categoria e um cenário válidos.", 400)
        key = request.headers.get("Idempotency-Key")
        if key is not None and not valid_uuid(key):
            return error("A chave de criação deve ser um UUID.", 400)
        item, inserted = store.create(body["category"], body["scenario"], g.request_id, key=key)
        return jsonify(item), 201 if inserted else 200

    @app.get("/api/solicitacoes/<ticket_id>")
    def detail(ticket_id):
        try:
            return jsonify(store.get(ticket_id))
        except KeyError:
            return error("Solicitação não encontrada.", 404)

    @app.post("/api/solicitacoes/<ticket_id>/reprocessar")
    def retry(ticket_id):
        if request.headers.get("Sec-Fetch-Site") == "cross-site":
            return error("Origem da solicitação inválida.", 403)
        try:
            return jsonify(store.retry(ticket_id, g.request_id))
        except KeyError:
            return error("Solicitação não encontrada.", 404)

    @app.errorhandler(Conflict)
    def conflict(exc):
        return error(str(exc), 409)

    @app.errorhandler(PyMongoError)
    def database_error(exc):
        g.failure_fields = {
            "dependency": "mongodb", "failure_source": "request",
            "operation": MONGO_OPERATIONS_BY_ENDPOINT.get(request.endpoint, "other"),
            "reason": mongo_failure_reason(exc), "error_type": type(exc).__name__,
        }
        return error("Não foi possível consultar o MongoDB. Tente novamente em instantes.", 503)

    @app.errorhandler(HTTPException)
    def http_error(exc):
        messages = {404: "Recurso não encontrado.", 405: "Método inválido.",
                    413: "A solicitação excede o limite de tamanho."}
        response = exc.get_response()
        response.data = app.json.dumps({"error": messages.get(exc.code, "Solicitação inválida."),
                                        "request_id": g.request_id})
        response.content_type = "application/json"
        return response

    @app.errorhandler(Exception)
    def unexpected(exc):
        telemetry.event("error", "app.error", request_id=g.request_id, error_type=type(exc).__name__)
        return error("Ocorreu um erro interno ao atender a solicitação.", 500)

    return app
