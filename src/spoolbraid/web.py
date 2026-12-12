import hashlib
import hmac
import json
import re
import secrets
import sqlite3
import time
from datetime import UTC, datetime

from flask import (
    Flask,
    Response,
    abort,
    flash,
    g,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from pydantic import ValidationError

from .connectors import secret
from .contracts import LIMIT, IntegrationError, Workflow, decode, packed


def signed(key, stamp, data):
    return hmac.new(key.encode(), stamp.encode() + b"." + data, hashlib.sha256).hexdigest()


def app_for(runtime, token, key):
    app = Flask(__name__)
    app.config.update(
        SECRET_KEY=key,
        TRUSTED_HOSTS=["127.0.0.1"],
        SESSION_COOKIE_HTTPONLY=True,
        SESSION_COOKIE_SAMESITE="Strict",
        MAX_CONTENT_LENGTH=LIMIT,
        MAX_FORM_MEMORY_SIZE=LIMIT,
    )

    @app.template_filter("utc")
    def utc(t):
        return datetime.fromtimestamp(t, UTC).strftime("%Y-%m-%d %H:%M:%SZ")

    @app.before_request
    def prepare():
        if request.routing_exception:
            raise request.routing_exception
        if request.endpoint in ("ingest", "static"):
            return None
        g.authed = session.get("auth", False)
        if request.method == "POST":
            proof = session.get("csrf")
            if not proof or not hmac.compare_digest(
                proof.encode(), request.form.get("csrf", "").encode()
            ):
                abort(403)
        if not g.authed and request.endpoint != "login":
            return redirect(url_for("login"))
        return None

    @app.context_processor
    def context():
        if "csrf" not in session:
            session["csrf"] = secrets.token_urlsafe(24)
        return {"csrf": session["csrf"]}

    @app.after_request
    def headers(response):
        response.headers["Cache-Control"] = "no-store"
        response.headers["Content-Security-Policy"] = (
            "default-src 'none'; style-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"
        )
        response.headers["X-Content-Type-Options"] = "nosniff"
        return response

    @app.errorhandler(IntegrationError)
    @app.errorhandler(ValidationError)
    def failure(error):
        return render_template("message.html", reason=str(error)[:1000]), 422

    @app.post("/hooks/<name>")
    def ingest(name):
        try:
            ref, workflow = runtime.active(name)
            if workflow.source.kind != "webhook":
                return Response("not a webhook source\n", status=404, mimetype="text/plain")
            if request.mimetype != "application/json":
                return Response("send JSON\n", status=415, mimetype="text/plain")
            stamp = request.headers.get("X-Event-Timestamp", "")
            supplied = request.headers.get("X-Event-Signature", "")
            if (
                not re.fullmatch("[0-9]{10}", stamp)
                or abs(time.time() - int(stamp)) > 300
                or not re.fullmatch("[a-f0-9]{64}", supplied)
            ):
                return Response(
                    "invalid signature or timestamp\n", status=401, mimetype="text/plain"
                )
            raw = request.get_data()
            signing_key = secret(workflow.source.credential)
            if len(signing_key) < 32:
                raise IntegrationError("connector-credential-too-short")
            if not hmac.compare_digest(supplied, signed(signing_key, stamp, raw)):
                return Response(
                    "invalid signature or timestamp\n", status=401, mimetype="text/plain"
                )
            out = runtime.webhook(name, ref, decode(raw))
            return Response(packed(out) + "\n", status=202, mimetype="application/json")
        except IntegrationError as exc:
            if exc.transient or exc.code.startswith("connector-credential"):
                status = 503
            elif exc.code == "integration-not-active":
                status = 404
            elif exc.code == "duplicate-event-id-with-different-payload":
                status = 409
            else:
                status = 400
            return Response(exc.code + "\n", status=status, mimetype="text/plain")
        except sqlite3.OperationalError:
            return Response("queue unavailable\n", status=503, mimetype="text/plain")

    @app.route("/login", methods=["GET", "POST"])
    def login():
        if request.method == "POST":
            if not hmac.compare_digest(request.form.get("token", "").encode(), token.encode()):
                return render_template("login.html", error=True), 401
            session.clear()
            session["auth"] = True
            return redirect(url_for("index"), 303)
        return render_template("login.html", error=False)

    @app.post("/logout")
    def logout():
        session.clear()
        return redirect(url_for("login"), 303)

    @app.get("/")
    def index():
        status = request.args.get("status")
        view = runtime.overview(status)
        return render_template("index.html", view=view, rows=view["jobs"], status=status)

    @app.get("/connectors")
    def connectors():
        return render_template("connectors.html", view=runtime.overview())

    @app.route("/register", methods=["GET", "POST"])
    def register():
        if request.method == "POST":
            spec = Workflow.model_validate(decode(request.form["manifest"]))
            ref = runtime.register(spec)
            if request.form.get("activate"):
                runtime.activate(ref)
            flash("Integration revision registered. " + ref[:12])
            return redirect(url_for("connectors"), 303)
        return render_template("register.html")

    @app.post("/revisions/<ref>/activate")
    def activate(ref):
        runtime.activate(ref)
        flash("Integration revision activated.")
        return redirect(url_for("connectors"), 303)

    @app.get("/deliveries/<ref>")
    def inspect(ref):
        row = runtime.inspect(ref)
        return render_template(
            "delivery.html", row=row, payload=json.dumps(row["payload"], indent=2)
        )

    @app.post("/deliveries/<ref>/replay")
    def replay(ref):
        runtime.replay(ref)
        flash("Dead letter queued for replay under the original delivery key.")
        return redirect(url_for("inspect", ref=ref), 303)

    return app
