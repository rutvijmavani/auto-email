"""Emails you from the autofill server, with the Gmail sender the rest of the project already uses
(GMAIL_EMAIL / GMAIL_APP_PASSWORD in .env; it writes to that same address)."""
import html
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))

from request_log import logger  # noqa: E402


def send(subject, text):
    """Never raises: a mail that fails must not break the fill. Gives back whether it was sent."""
    try:
        from outreach.report_templates.base import send_report_email
        return send_report_email(subject, "<pre>%s</pre>" % html.escape(text))
    except Exception as e:
        logger.warning("autofill email not sent: %r", e)
        return False
