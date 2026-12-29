import base64
import hmac
import json
import os
import secrets
import time
from datetime import datetime, timezone

import requests as _requests
from flask import Flask, g, request, jsonify, make_response
from dotenv import load_dotenv
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import Flow
from googleapiclient.discovery import build

load_dotenv()

from logger import get_logger, init_logging, cleanup_logs_if_due
from config import (
    ENRICHMENT_ON_DEMAND,
    HEAD_CHECK_CACHE_TTL_S,
    HEAD_CHECK_ON_DEMAND,
    REDIS_EMAIL_PUSH,
)
from auth.flask_guard import bearer_token, require_role
from auth.service import AuthError, session_key, session_user_id, sign_in, sign_out, sign_up
from autofill_decision import service as decision_log
from autofill_fill_log import service as fill_log
from db.applications import add_application
from db.connection import get_conn
from db.gmail_tokens import get_binding_by_email, upsert_token
from workers.redis_client import get_redis

_GMAIL_SCOPES       = ["https://www.googleapis.com/auth/gmail.readonly"]
_CLIENT_ID          = os.environ.get("GMAIL_CLIENT_ID", "")
_CLIENT_SECRET      = os.environ.get("GMAIL_CLIENT_SECRET", "")
_REDIRECT_URI       = os.environ.get("GMAIL_OAUTH_REDIRECT_URI", "")  # fallback when Gist unavailable
_PUBSUB_TOPIC       = os.environ.get("GMAIL_PUBSUB_TOPIC", "")
_GIST_CONFIG_URL    = os.environ.get("GIST_CONFIG_URL", "")  # same Gist used by Chrome extension

init_logging('api')
logger = get_logger(__name__)

try:
    from workers.startup import validate_startup
    validate_startup("api", check_db=False, check_config=False)
except SystemExit as _startup_exc:
    raise RuntimeError(
        "api: Redis startup check failed — see stderr above"
    ) from _startup_exc

app = Flask(__name__)

_API_KEY = os.environ.get('EXTENSION_API_KEY', '')


def _cors(response):
    response.headers['Access-Control-Allow-Origin'] = '*'
    response.headers['Access-Control-Allow-Headers'] = 'Content-Type, X-API-Key, Authorization'
    response.headers['Access-Control-Allow-Methods'] = 'POST, GET, OPTIONS'
    return response


def _cors_preflight():
    return _cors(make_response('', 204))


@app.before_request
def before_request():
    cleanup_logs_if_due()


@app.after_request
def after_request(response):
    return _cors(response)


@app.route('/health', methods=['GET'])
def health():
    logger.debug("health check")
    return jsonify({'status': 'ok', 'time': datetime.utcnow().isoformat()})


@app.route('/log-error', methods=['POST'])
def log_error_endpoint():
    if _API_KEY and not hmac.compare_digest(request.headers.get('X-API-Key', ''), _API_KEY):
        return jsonify({'error': 'unauthorized'}), 401

    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return '', 204

    level   = str(data.get('level', 'error')).lower()
    message = str(data.get('message', ''))[:500]
    context = data.get('context', {})
    if not isinstance(context, dict):
        context = {}

    log_fn = {
        'error':   logger.error,
        'warning': logger.warning,
        'info':    logger.info,
    }.get(level, logger.error)

    log_fn("[extension] %s | %s", message, context)
    return '', 204


@app.route('/auth/<action>', methods=['OPTIONS'])
def auth_options(action):
    return _cors_preflight()


def _json_object():
    """The request's JSON when it is an object; anything else (a list, a number, no JSON) counts as empty."""
    data = request.get_json(silent=True)
    return data if isinstance(data, dict) else {}


def _auth_reply(work):
    """Runs `work` and answers with its result, or with the AuthError's message and status."""
    try:
        return jsonify(work()), 200
    except AuthError as e:
        return jsonify({'error': str(e)}), e.status


@app.route('/auth/sign-up', methods=['POST'])
def auth_sign_up():
    data = _json_object()
    return _auth_reply(lambda: sign_up(data.get('email'), data.get('name'), data.get('password')))


@app.route('/auth/sign-in', methods=['POST'])
def auth_sign_in():
    data = _json_object()
    return _auth_reply(lambda: sign_in(data.get('email'), data.get('password')))


@app.route('/auth/sign-out', methods=['POST'])
def auth_sign_out():
    return _auth_reply(lambda: sign_out(bearer_token()) or {'ok': True})


@app.route('/auth/me', methods=['GET'])
@require_role()
def auth_me():
    return jsonify(g.user)


@app.route('/add-application', methods=['OPTIONS'])
def add_application_options():
    return _cors(make_response('', 204))


@app.route('/add-application', methods=['POST'])
@require_role()
def add_application_endpoint():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        logger.warning("invalid payload — expected JSON object, got %s", type(data).__name__)
        data = {}

    company   = (data.get('company')   or '').strip()
    job_url   = (data.get('job_url')   or '').strip()
    job_title = (data.get('job_title') or '').strip() or None
    status    = data.get('status', 'active')
    user_id = g.user['id']  # who is signed in, never what the request claims

    if not company:
        logger.warning("rejected request — missing company")
        return jsonify({'error': 'company is required'}), 400
    if not job_url:
        logger.warning("rejected request — missing job_url (company=%r)", company)
        return jsonify({'error': 'job_url is required'}), 400
    if status not in ('active', 'prospective'):
        status = 'active'

    try:
        app_id, created = add_application(
            company=company,
            job_url=job_url,
            job_title=job_title,
            status_override=status,
            user_id=user_id,
        )
    except Exception as e:
        logger.error("add_application failed for company=%r user_id=%s: %s", company, user_id, e, exc_info=True)
        return jsonify({'error': 'failed to insert'}), 500

    if app_id is None:
        logger.error("add_application returned None for company=%r user_id=%s", company, user_id)
        return jsonify({'error': 'failed to insert'}), 500

    if created:
        logger.info("added application id=%s company=%r user_id=%s status=%s", app_id, company, user_id, status)
    else:
        logger.info("duplicate application id=%s company=%r user_id=%s", app_id, company, user_id)
    # The Submit popup's guesses, when it sent them: kept to measure how often the user corrects them.
    # Also on a retry: the application may be saved while its first log write was not. The write keeps
    # the first row it gets, so a retry never doubles it.
    if data.get('decision') is not None:
        decision_log.record(app_id, data['decision'], company, job_title)

    return jsonify({'id': app_id, 'created': created}), 201 if created else 200


@app.route('/autofill/fills', methods=['POST'])
@require_role()
def autofill_fills_endpoint():
    """The application log (design 11.8): the fills of a submitted application, numbers only."""
    data = request.get_json(silent=True)
    if not isinstance(data, dict) or not isinstance(data.get('fills'), list):
        return jsonify({'error': 'fills must be a list'}), 400
    user_id = g.user['id']  # who is signed in, never what the request claims
    try:
        new, skipped, taken = fill_log.record(user_id, data['fills'])
    except Exception:
        logger.error("fill log not written (user_id=%s)", user_id, exc_info=True)
        return jsonify({'error': 'failed to save'}), 500
    return jsonify({'new': new, 'skipped': skipped, 'taken': taken})   # the sender keeps whatever is not taken


# ── Gmail Push Notifications ──────────────────────────────────────────────────

@app.route('/email-push', methods=['POST'])
def email_push():
    """
    Pub/Sub push endpoint. Called by Google Cloud Pub/Sub when a new email
    arrives in a monitored Gmail inbox.

    Pub/Sub delivers a JSON envelope:
        {"message": {"data": "<base64>", "messageId": "..."}, "subscription": "..."}

    The base64-decoded data is:
        {"emailAddress": "user@gmail.com", "historyId": "12345"}

    Authentication: the Pub/Sub push subscription URL must include
    ?token=<EXTENSION_API_KEY> so only Google's authenticated calls are
    accepted. Unauthenticated requests are rejected before any decoding.

    We write this to the Redis queue and return 200 immediately.
    Pub/Sub retries if we return non-200, so Redis write failures return 500.
    """
    if not _API_KEY or not hmac.compare_digest(request.args.get("token", ""), _API_KEY):
        logger.warning("email-push: unauthorized request from %s", request.remote_addr)
        return '', 401

    envelope = request.get_json(silent=True)
    if not envelope or "message" not in envelope:
        logger.warning("email-push: malformed envelope — ignoring")
        return '', 204

    try:
        data = json.loads(base64.b64decode(envelope["message"]["data"]).decode())
        email_address = data["emailAddress"]
        history_id    = str(data["historyId"])
    except Exception as e:
        logger.warning("email-push: failed to decode message: %s", e)
        return '', 204

    # Name the account and connection that hold the address now: if the address moves to another account
    # before the worker reads this, the worker discards it instead of running it under the new holder.
    try:
        binding = get_binding_by_email(email_address)
    except Exception as e:
        logger.error("email-push: binding lookup failed for %s: %s", email_address, e)
        return '', 500  # tell Pub/Sub to retry
    if not binding:
        # Nobody holds this address now. A push queued without a holder would run under whoever connects it
        # next, which is what the binding exists to prevent; Gmail will push again for mail that arrives later.
        logger.warning("email-push: no account holds %s — discarded", email_address)
        return '', 200
    notification = {"email": email_address, "history_id": history_id,
                    "user_id": binding["user_id"], "connection_no": binding["connection_no"]}
    payload = json.dumps(notification)
    try:
        get_redis().lpush(REDIS_EMAIL_PUSH, payload)
    except Exception as e:
        logger.error("email-push: Redis write failed for %s: %s", email_address, e)
        return '', 500  # tell Pub/Sub to retry

    logger.info("email-push queued email=%s history_id=%s", email_address, history_id)
    return '', 200


# ── Gmail OAuth ───────────────────────────────────────────────────────────────

def _get_redirect_uri() -> str:
    """
    Return the OAuth redirect URI for the current tunnel URL.

    Fetches api_base from the GitHub Gist (kept current by tunnel_manager.py)
    and appends /oauth/callback. Falls back to GMAIL_OAUTH_REDIRECT_URI env var
    when the Gist is unreachable or GIST_CONFIG_URL is not set.
    """
    if _GIST_CONFIG_URL:
        try:
            resp = _requests.get(_GIST_CONFIG_URL, timeout=5)
            base = resp.json().get("api_base", "").rstrip("/")
            if base:
                return f"{base}/oauth/callback"
        except Exception as exc:
            logger.warning("oauth: Gist fetch failed, falling back to env var: %s", exc)
    return _REDIRECT_URI


def _make_flow(redirect_uri: str) -> Flow:
    return Flow.from_client_config(
        client_config={
            "web": {
                "client_id":     _CLIENT_ID,
                "client_secret": _CLIENT_SECRET,
                "auth_uri":      "https://accounts.google.com/o/oauth2/auth",
                "token_uri":     "https://oauth2.googleapis.com/token",
            }
        },
        scopes=_GMAIL_SCOPES,
        redirect_uri=redirect_uri,
    )


_OAUTH_NONCE_TTL = 600   # seconds — nonce expires after 10 minutes


@app.route('/oauth/start', methods=['POST'])
@require_role()
def oauth_start():
    """
    Begin the OAuth flow for the signed-in user. Answers with the Google consent URL
    ({"url": ...}); the client then sends the browser there. On approval, Google calls
    /oauth/callback.

    The account to link is the signed-in one (g.user), never a user_id the request names:
    Google consent authorizes a mailbox, not the Pipeline account it is attached to.
    The OAuth state param carries a one-time server-generated nonce (not user_id
    directly) so user_id is never exposed in the redirect URI. The nonce also remembers which sign-in
    started it: if that sign-in ends before Google calls back (sign-out, password reset), the callback refuses.
    """
    user_id = g.user['id']

    redirect_uri = _get_redirect_uri()
    nonce = secrets.token_urlsafe(32)
    try:
        get_redis().set(
            f"oauth:nonce:{nonce}",
            json.dumps({"user_id": user_id, "redirect_uri": redirect_uri, "session": session_key(bearer_token())}),
            ex=_OAUTH_NONCE_TTL,
        )
    except Exception as e:
        logger.error("oauth/start: failed to store nonce for user_id=%s: %s", user_id, e)
        return jsonify({"error": "internal error"}), 500

    auth_url, _ = _make_flow(redirect_uri).authorization_url(
        access_type="offline",
        include_granted_scopes="true",
        prompt="consent",   # force refresh token on every auth
        state=nonce,
    )
    logger.info("oauth/start: consent url issued for user_id=%s", user_id)
    return jsonify({"url": auth_url})


@app.route('/oauth/callback')
def oauth_callback():
    """
    OAuth callback — Google redirects here after the user grants access.
    Exchanges the auth code for tokens, stores the encrypted refresh token,
    and starts the Gmail watch for this user.

    The state param is a one-time nonce mapped to user_id in Redis. The nonce
    is consumed exactly once — missing, expired, or replayed nonces are rejected.
    """
    nonce = request.args.get("state", "")
    code  = request.args.get("code")
    error = request.args.get("error")

    if error:
        logger.warning("oauth/callback: nonce=%s denied access: %s", nonce, error)
        return jsonify({"error": "access denied", "detail": error}), 400

    if not code or not nonce:
        return jsonify({"error": "missing code or state"}), 400

    # Resolve and consume the nonce — reject if missing, expired, or replayed
    try:
        raw = get_redis().getdel(f"oauth:nonce:{nonce}")
    except Exception as e:
        logger.error("oauth/callback: Redis error resolving nonce: %s", e)
        return jsonify({"error": "internal error"}), 500

    if raw is None:
        logger.warning("oauth/callback: unknown or expired nonce=%s", nonce)
        return jsonify({"error": "invalid or expired state"}), 400

    try:
        data = json.loads(raw)
        user_id      = int(data["user_id"])
        redirect_uri = data.get("redirect_uri") or _REDIRECT_URI
        session      = data.get("session")
    except (ValueError, TypeError, KeyError):
        logger.error("oauth/callback: corrupt nonce value for nonce=%s", nonce)
        return jsonify({"error": "internal error"}), 500

    if session_user_id(session) != user_id:
        logger.warning("oauth/callback: the sign-in that started this authorization has ended (user_id=%s)", user_id)
        return jsonify({"error": "the sign-in that started this authorization has ended"}), 400

    try:
        flow = _make_flow(redirect_uri)
        flow.fetch_token(code=code)
        creds = flow.credentials
    except Exception as e:
        logger.error("oauth/callback: token exchange failed for user_id=%s: %s", user_id, e)
        return jsonify({"error": "token exchange failed"}), 500

    # Set up the Gmail watch first, then store the connection and its watch in ONE write: a failure here
    # changes nothing, so the user keeps the connection they had (token, cursor and watch together).
    try:
        gmail = build("gmail", "v1", credentials=creds)
        gmail_email = gmail.users().getProfile(userId="me").execute()["emailAddress"]
        watch = gmail.users().watch(
            userId="me",
            body={"topicName": _PUBSUB_TOPIC, "labelIds": ["INBOX"]},
        ).execute()
        expires_at = datetime.fromtimestamp(int(watch["expiration"]) / 1000, tz=timezone.utc).isoformat()
    except Exception as e:
        logger.error("oauth/callback: watch setup failed for user_id=%s: %s", user_id, e)
        return jsonify({"error": "watch setup failed — nothing was changed, retry /oauth/start"}), 500

    try:
        stored = upsert_token(user_id, gmail_email, creds.refresh_token, str(watch["historyId"]), expires_at, session)
    except Exception as e:
        logger.error("oauth/callback: failed to store connection for user_id=%s: %s", user_id, e)
        return jsonify({"error": "failed to store token"}), 500
    if not stored:   # the sign-in ended after the first check, while the token exchange and watch were running
        return jsonify({"error": "the sign-in that started this authorization has ended"}), 400
    logger.info("oauth/callback: connected user_id=%s email=%s watch expires=%s", user_id, gmail_email, expires_at)

    return jsonify({"status": "authorized", "email": gmail_email})


_VERIFY_STALE_DAYS = 30  # re-verify after this many days


def _trigger_enrichment(fein: str, r=None) -> bool:
    """LPUSH fein to enrichment:on_demand for immediate re-enrichment. Returns True iff enqueued."""
    try:
        _r = r if r is not None else get_redis()
        member = json.dumps({"fein": fein, "trigger": "on_demand", "source": None, "tier": "on_demand"})
        _r.lpush(ENRICHMENT_ON_DEMAND, member)
        logger.info("verify-company: queued re-enrichment fein=%s → enrichment:on_demand", fein)
        return True
    except Exception as exc:
        logger.error("verify-company: failed to queue re-enrichment fein=%s: %s", fein, exc)
        return False


@app.route('/verify-company', methods=['POST', 'OPTIONS'])
def verify_company():
    """
    On-demand career URL verification. Called by the UI/extension when a user
    visits a company page. Always returns immediately with cached data.
    If the careers_url fails a HEAD check, re-enrichment is triggered silently.

    POST body: {"fein": "123456789", "user_id": 1}   (user_id optional)
    Response:  {"careers_url": "...", "ats_platform": "...", "stale": bool}
    """
    if request.method == 'OPTIONS':
        return _cors_preflight()

    if not _API_KEY:
        return jsonify({'error': 'API key not configured'}), 503
    _received_key = request.headers.get('X-API-Key', '')
    try:
        _authorized = hmac.compare_digest(_received_key.encode(), _API_KEY.encode())
    except (UnicodeEncodeError, AttributeError):
        _authorized = False
    if not _authorized:
        return jsonify({'error': 'unauthorized'}), 401

    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({'error': 'request body must be a JSON object'}), 400
    fein = data.get('fein')
    if not isinstance(fein, str) or not fein.strip():
        return jsonify({'error': 'fein is required'}), 400
    fein = fein.strip()
    if not fein.isdigit() or len(fein) != 9:
        return jsonify({'error': 'fein must be a 9-digit number'}), 400

    conn = get_conn()
    try:
        row = conn.execute("""
            SELECT
                f.employer_fein,
                f.public_domain,
                f.careers_url,
                f.careers_url_verified_at,
                ca.platform AS ats_platform,
                ca.slug     AS ats_slug
            FROM fein_domain_map f
            LEFT JOIN company_ats ca ON ca.employer_fein = f.employer_fein
                                    AND ca.stale_since IS NULL
            WHERE f.employer_fein = %s
            ORDER BY ca.priority DESC NULLS LAST,
                     ca.detected_at DESC NULLS LAST,
                     ca.slug NULLS LAST
            LIMIT 1
        """, (fein,)).fetchone()
    except Exception as exc:
        logger.error("verify-company: DB error for fein=%s: %s", fein, exc)
        return jsonify({'error': 'internal error'}), 500
    finally:
        try:
            conn.rollback()
        except Exception:
            pass
        conn.close()

    if row is None:
        return jsonify({'error': 'company not found'}), 404

    careers_url = row['careers_url']
    # Determine staleness synchronously from DB timestamp; the background HEAD
    # check will trigger re-enrichment if needed but can't update this response.
    _verified_at = row.get('careers_url_verified_at')
    if not careers_url:
        _is_stale = True
    elif _verified_at is None:
        _is_stale = True  # never verified
    else:
        if _verified_at.tzinfo is None:  # guard: psycopg2 returns aware for TIMESTAMPTZ, but be safe
            _verified_at = _verified_at.replace(tzinfo=timezone.utc)
        _age_days = (datetime.now(timezone.utc) - _verified_at).days
        _is_stale = _age_days >= _VERIFY_STALE_DAYS
    payload = {
        'careers_url':  careers_url,
        'ats_platform': row['ats_platform'],
        'ats_slug':     row['ats_slug'],
        'stale':        _is_stale,
    }

    try:
        _r_client = get_redis()
    except Exception:
        _r_client = None

    if not careers_url:
        # No careers URL — queue full enrichment to find one (cooldown: same TTL as head-check)
        _cooldown_key = f"verify_company:cooldown:{fein}"
        _claimed = False
        try:
            _set_ok = _r_client is None or _r_client.set(
                _cooldown_key, 1, nx=True, ex=HEAD_CHECK_CACHE_TTL_S
            )
            _claimed = _r_client is not None and bool(_set_ok)
        except Exception as exc:
            logger.warning("verify-company: Redis SET cooldown failed fein=%s — triggering anyway: %s", fein, exc)
            _set_ok = True
        if _set_ok and not _trigger_enrichment(fein, _r_client) and _claimed:
            # Enqueue failed — release cooldown so the next request can retry
            try:
                _r_client.delete(_cooldown_key)
            except Exception as exc:
                logger.error("verify-company: failed to release cooldown fein=%s: %s", fein, exc)
    else:
        # careers URL known — delegate liveness check to head_check_worker
        try:
            if _r_client is not None:
                _cooldown_key = f"verify_company:cooldown:{fein}"
                if _r_client.set(_cooldown_key, 1, nx=True, ex=HEAD_CHECK_CACHE_TTL_S):
                    try:
                        _r_client.lpush(
                            HEAD_CHECK_ON_DEMAND,
                            json.dumps({"fein": fein, "trigger": "on_demand", "source": None}),
                        )
                        logger.info("verify-company: queued head check fein=%s → head_check:on_demand", fein)
                    except Exception as exc:
                        logger.error("verify-company: failed to queue head check fein=%s: %s", fein, exc)
                        _r_client.delete(_cooldown_key)
        except Exception as exc:
            logger.error("verify-company: failed to queue head check fein=%s: %s", fein, exc)

    return jsonify(payload), 200


if __name__ == '__main__':
    port = int(os.environ.get('EXTENSION_API_PORT', 5000))
    logger.info("pipeline-api starting on port %s", port)
    app.run(host='0.0.0.0', port=port)
