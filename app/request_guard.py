"""Protect browser writes, including sign-in and initial setup."""
import secrets
from flask import jsonify, request, session


def install_request_guard(app):
    @app.template_global()
    def form_token():
        if "_form_token" not in session:
            session["_form_token"] = secrets.token_urlsafe(32)
        return session["_form_token"]

    @app.before_request
    def check_write():
        if request.method in {"GET", "HEAD", "OPTIONS"}:
            return None
        # Reverse proxies must preserve the public Host. Never trust arbitrary
        # forwarded headers. HTTPS may terminate at the reverse proxy.
        origin = request.headers.get("Origin", "")
        allowed = {"https://" + request.host}
        if not request.is_secure and not app.config["SESSION_COOKIE_SECURE"]:
            allowed.add("http://" + request.host)
        site = request.headers.get("Sec-Fetch-Site")
        if site in (None, "same-origin"):
            if origin in allowed:
                return None
            # A no-referrer policy can produce Origin: null on form navigation.
            if origin in ("", "null"):
                token = session.get("_form_token")
                supplied = request.form.get("_form_token", "")
                if token and supplied.isascii() and secrets.compare_digest(token, supplied):
                    return None
        return jsonify(ok=False, error="Request origin could not be verified. Reload and retry."), 403
