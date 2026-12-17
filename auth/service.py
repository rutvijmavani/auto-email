"""The sign-in rules. Both the Flask API and Streamlit call these functions, nothing else decides who someone is."""
import hashlib
import re
import secrets

from config import (AUTH_FAILED_WINDOW_MINUTES, AUTH_MAX_FAILED_SIGNINS, AUTH_PASSWORD_MIN_LENGTH,
                    AUTH_SESSION_DAYS)
from db import auth as store
from db.schema_auth import ROLES

from auth.passwords import hash_password, spend_the_same_time, verify_password

_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class AuthError(Exception):
    """`status` is the HTTP code the API answers with; the message is safe to show the person."""

    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status


def _token_hash(token):
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _clean_email(email):
    email = (email or "").strip().lower()
    if not _EMAIL.match(email):
        raise AuthError("Enter a valid email address.")
    return email


def _check_password(password):
    if len(password or "") < AUTH_PASSWORD_MIN_LENGTH:
        raise AuthError("The password needs at least %d characters." % AUTH_PASSWORD_MIN_LENGTH)


def _public(user):
    return {"id": user["id"], "email": user["email"], "name": user["name"], "role": user["role"]}


def _start_session(user):
    token = secrets.token_urlsafe(32)
    store.insert_session(_token_hash(token), user["id"], AUTH_SESSION_DAYS)
    return {"token": token, "user": _public(user)}


def sign_up(email, name, password):
    """Makes a normal user (never an admin) and signs them in."""
    email, name = _clean_email(email), (name or "").strip()
    if not name:
        raise AuthError("Enter your name.")
    _check_password(password)
    user = store.create_user(email, name, hash_password(password))
    if user is None:
        raise AuthError("That email already has an account. Sign in instead.", 409)
    return _start_session(user)


def sign_in(email, password):
    email = _clean_email(email)
    if store.count_recent_failed_signins(email, AUTH_FAILED_WINDOW_MINUTES) >= AUTH_MAX_FAILED_SIGNINS:
        raise AuthError("Too many wrong passwords. Try again in %d minutes." % AUTH_FAILED_WINDOW_MINUTES, 429)
    user = store.find_user_by_email(email)
    if user is None:
        spend_the_same_time(password or "")
    if user is None or not verify_password(password or "", user["password_hash"]) or not user["is_active"]:
        store.record_failed_signin(email)
        raise AuthError("Wrong email or password.", 401)
    store.clear_failed_signins(email)
    return _start_session(user)


def user_for_token(token):
    """The signed-in user for this token as {id, email, name, role}, or None."""
    if not token:
        return None
    user = store.find_user_by_token_hash(_token_hash(token))
    return _public(user) if user and user["is_active"] else None


def sign_out(token):
    if token:
        store.delete_session(_token_hash(token))


def set_role(email, role):
    """Admin work: used by scripts/auth_admin.py. Nobody can reach it through sign-up."""
    if role not in ROLES:
        raise AuthError("The role must be one of: %s." % ", ".join(ROLES))
    if not store.set_role(_clean_email(email), role):
        raise AuthError("No user with that email.", 404)


def set_password(email, password):
    """Admin work (also how a user who existed before sign-in gets a first password). Signs them out everywhere."""
    email = _clean_email(email)
    _check_password(password)
    user = store.find_user_by_email(email)
    if user is None:
        raise AuthError("No user with that email.", 404)
    store.set_password_hash(email, hash_password(password))
    store.delete_sessions_of_user(user["id"])
    store.clear_failed_signins(email)
