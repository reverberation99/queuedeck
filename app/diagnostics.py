"""Use only fixed event labels and status codes at application error boundaries."""
import logging
import requests
from flask import request, jsonify

_log = logging.getLogger("queuedeck")


def public_error(exc):
    if isinstance(exc, requests.Timeout):
        return "Provider timed out"
    if isinstance(exc, requests.ConnectionError):
        return "Provider connection failed"
    if isinstance(exc, requests.RequestException):
        status = getattr(exc.response, "status_code", None)
        return f"Provider returned HTTP {status}" if isinstance(status, int) else "Provider request failed"
    return "Unable to complete this operation"


def event(label, *, warning=False):
    # Never accept formatted upstream messages, URLs, headers or user input.
    _log.log(logging.WARNING if warning else logging.DEBUG, "%s", label)


def configure(app):
    def log_exception(info):
        # The standard exception repr and traceback can include a complete URL.
        frames = info[2]
        line = 0
        while frames:
            if frames.tb_frame.f_globals.get('__name__', '').startswith('app.'):
                line = frames.tb_lineno
            frames = frames.tb_next
        _log.error("Unhandled %s in %s at line %d", info[0].__name__, request.endpoint, line)

    app.log_exception = log_exception

    @app.errorhandler(requests.RequestException)
    def provider_error(exc):
        message = public_error(exc)
        _log.warning("%s in %s", message, request.endpoint)
        return jsonify(ok=False, error=message), 504 if isinstance(exc, requests.Timeout) else 502
