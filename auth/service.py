"""The sign-in rules. Both the Flask API and Streamlit call these functions, nothing else decides who someone is."""
import functools
import hashlib
import re
import secrets

from config import (AUTH_EMAIL_MAX_LENGTH, AUTH_FAILED_WINDOW_MINUTES, AUTH_MAX_FAILED_SIGNINS,
                    AUTH_MAX_SIGNUPS, AUTH_PASSWORD_MIN_LENGTH, AUTH_SESSION_DAYS,
                    AUTH_SIGNUP_WINDOW_MINUTES)
from db import auth as store
from db.schema_auth import ROLES

from auth.passwords import PasswordWorkBusy, hash_password, spend_the_same_time, verify_password

_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class AuthError(Exception):
    """`status` is the HTTP code the API answers with; the message is safe to show the person."""

    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status


def _busy_is_429(func):
    """Password work is capped per process (auth/passwords.py); when no slot frees up in time, answer 429."""
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except PasswordWorkBusy:
            raise AuthError("The server is busy checking passwords. Try again in a moment.", 429) from None
    return wrapper


def _token_hash(token):
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _text(value, what):
    """A field the person typed must be text (or missing); anything else is a bad request, not a crash."""
    if value is None:
        return ""
    if not isinstance(value, str):
        raise AuthError("The %s must be text." % what)
    if "\x00" in value:   # the database's text type cannot hold NUL: refuse it here, not as a 500
        raise AuthError("The %s has a character that cannot be saved." % what)
    try:
        value.encode("utf-8")   # a lone surrogate (valid in JSON) cannot be stored or hashed: refuse it here, not as a 500
    except UnicodeEncodeError:
        raise AuthError("The %s has a character that cannot be saved." % what) from None
    return value


def _clean_email(email):
    email = _text(email, "email").strip().lower()
    # The length check comes first: the pattern can take quadratic time on a very long string of dots.
    if len(email) > AUTH_EMAIL_MAX_LENGTH or not _EMAIL.match(email):
        raise AuthError("Enter a valid email address.")
    return email


def _check_password(password):
    if len(_text(password, "password")) < AUTH_PASSWORD_MIN_LENGTH:
        raise AuthError("The password needs at least %d characters." % AUTH_PASSWORD_MIN_LENGTH)


def _public(user):
    return {"id": user["id"], "email": user["email"], "name": user["name"], "role": user["role"]}


def _start_session(user, password_hash):
    """`password_hash` is the one the password was checked against and the role is the one seen then:
    if a reset or a role change happened since, no session starts."""
    token = secrets.token_urlsafe(32)
    if not store.insert_session(_token_hash(token), user["id"], AUTH_SESSION_DAYS, password_hash, user["role"]):
        raise AuthError("Wrong email or password.", 401)
    return {"token": token, "user": _public(user)}


@_busy_is_429
def sign_up(email, name, password):
    """Makes a normal user (never an admin) and signs them in."""
    email, name = _clean_email(email), _text(name, "name").strip()
    if not name:
        raise AuthError("Enter your name.")
    _check_password(password)
    # Before the costly hash: the public tunnel in front of the API sets no request limit of its own.
    store.purge_stale_auth_rows(AUTH_FAILED_WINDOW_MINUTES, AUTH_SIGNUP_WINDOW_MINUTES)
    if store.record_signup_attempt(AUTH_SIGNUP_WINDOW_MINUTES) > AUTH_MAX_SIGNUPS:
        raise AuthError("Too many sign-ups right now. Try again in %d minutes." % AUTH_SIGNUP_WINDOW_MINUTES, 429)
    password_hash = hash_password(password)
    token = secrets.token_urlsafe(32)
    # Account and first session in one transaction: if the session cannot be written, no account is left.
    user = store.create_user_with_session(email, name, password_hash, _token_hash(token), AUTH_SESSION_DAYS)
    if user is None:
        raise AuthError("That email already has an account. Sign in instead.", 409)
    return {"token": token, "user": _public(user)}


@_busy_is_429
def sign_in(email, password):
    email = _clean_email(email)
    password = _text(password, "password")
    store.purge_stale_auth_rows(AUTH_FAILED_WINDOW_MINUTES, AUTH_SIGNUP_WINDOW_MINUTES)   # runs at every sign-in: no separate cron job to forget
    if store.count_recent_failed_signins(email, AUTH_FAILED_WINDOW_MINUTES) >= AUTH_MAX_FAILED_SIGNINS:
        raise AuthError("Too many wrong passwords. Try again in %d minutes." % AUTH_FAILED_WINDOW_MINUTES, 429)
    user = store.find_user_by_email(email)
    if user is None:
        spend_the_same_time(password or "")
    if user is None or not verify_password(password or "", user["password_hash"]) or not user["is_active"]:
        store.record_failed_signin(email)
        raise AuthError("Wrong email or password.", 401)
    store.clear_failed_signins(email)
    return _start_session(user, user["password_hash"])


def user_for_token(token):
    """The signed-in user for this token as {id, email, name, role}, or None."""
    if not token:
        return None
    user = store.find_user_by_token_hash(_token_hash(token))
    return _public(user) if user and user["is_active"] else None


def session_key(token):
    """A stable name for this sign-in (not the token), to remember which sign-in started something."""
    return _token_hash(token)


def session_user_id(key):
    """Id of the user this sign-in still belongs to, or None once it ended (sign-out, expiry, password
    change, role change, account turned off)."""
    user = store.find_user_by_token_hash(key) if key else None
    return user["id"] if user and user["is_active"] else None


def sign_out(token):
    if token:
        store.delete_session(_token_hash(token))


def set_role(email, role):
    """Admin work: used by scripts/auth_admin.py. Nobody can reach it through sign-up.
    Making someone an admin signs that account out everywhere: sign-up proves no ownership of an
    email, so a sign-in opened before the grant must not inherit the role (the new admin signs in again)."""
    if role not in ROLES:
        raise AuthError("The role must be one of: %s." % ", ".join(ROLES))
    email = _clean_email(email)
    if not store.set_role(_the_one_account(email), role):
        raise AuthError("No user with that email.", 404)


def _the_one_account(email):
    """Id of the single account with this email. Admin commands change ONE account, and the password step
    and the role step must be the same one: with two accounts matching apart from case, refuse and change nothing."""
    ids = store.find_user_ids_by_email(email)
    if not ids:
        raise AuthError("No user with that email.", 404)
    if len(ids) > 1:
        raise AuthError("More than one account matches that email apart from case (ids %s). "
                        "Nothing changed: remove or rename the extra rows first." % ", ".join(map(str, ids)), 409)
    return ids[0]


@_busy_is_429
def set_password(email, password):
    """Admin work (also how a user who existed before sign-in gets a first password). Signs them out everywhere."""
    email = _clean_email(email)
    _check_password(password)
    store.replace_password(_the_one_account(email), hash_password(password))   # new password + all sign-ins ended, together
    store.clear_failed_signins(email)
