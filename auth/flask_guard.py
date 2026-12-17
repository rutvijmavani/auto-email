"""The server check for Flask: who is asking, and are they allowed. Used as a decorator on a route."""
import functools

from flask import g, jsonify, request

from auth.service import user_for_token


def bearer_token():
    header = request.headers.get("Authorization", "")
    return header[7:].strip() if header.lower().startswith("bearer ") else ""


def require_role(role=None):
    """Signed in is enough when `role` is None; `role="admin"` lets only admins in.
    The user is then in `flask.g.user`. 401 = not signed in, 403 = signed in but not allowed."""
    def decorator(view):
        @functools.wraps(view)
        def guarded(*args, **kwargs):
            user = user_for_token(bearer_token())
            if user is None:
                return jsonify({"error": "sign in required"}), 401
            if role is not None and user["role"] != role:
                return jsonify({"error": "not allowed"}), 403
            g.user = user
            return view(*args, **kwargs)
        return guarded
    return decorator
