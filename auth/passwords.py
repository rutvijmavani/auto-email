"""Password hashing with scrypt from the standard library. This file does only that."""
import base64
import hashlib
import hmac
import secrets

from config import AUTH_SCRYPT_N

_R, _P, _KEY_BYTES, _SALT_BYTES = 8, 1, 32, 16


def _derive(password, salt, n):
    return hashlib.scrypt(password.encode("utf-8"), salt=salt, n=n, r=_R, p=_P,
                          maxmem=128 * n * _R * 2 + 1024 * 1024, dklen=_KEY_BYTES)


def hash_password(password):
    """A text that holds the cost, the salt and the hash: scrypt$n$salt$hash."""
    salt = secrets.token_bytes(_SALT_BYTES)
    return "scrypt$%d$%s$%s" % (AUTH_SCRYPT_N, base64.b64encode(salt).decode(),
                                base64.b64encode(_derive(password, salt, AUTH_SCRYPT_N)).decode())


def verify_password(password, stored):
    """True only when `password` matches `stored`. A missing or damaged `stored` is simply False."""
    try:
        kind, n, salt, expected = stored.split("$")
        if kind != "scrypt":
            return False
        got = _derive(password, base64.b64decode(salt), int(n))
        return hmac.compare_digest(got, base64.b64decode(expected))
    except (AttributeError, ValueError, OverflowError):  # OverflowError: a damaged cost too big to use
        return False


_dummy_hash = None


def _dummy():
    """A valid hash made once and kept, so an unknown email costs one derivation, like a wrong password."""
    global _dummy_hash
    if _dummy_hash is None:
        _dummy_hash = hash_password("x")
    return _dummy_hash


def spend_the_same_time(password):
    """Used when the email is unknown, so "no such email" and "wrong password" take equally long."""
    verify_password(password, _dummy())
