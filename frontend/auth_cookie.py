"""
frontend/auth_cookie.py — keeps the sign-in token in a browser cookie so a refresh does not sign you out.

Streamlit can read cookies (st.context.cookies) but not set them, so a tiny script in a zero-height
frame sets or deletes the cookie on the page that contains it. This file does only that.
Note: st.context.cookies shows the cookies the browser sent when the tab connected; it does not change
until the tab is refreshed, so callers must not trust it again after a sign-out in the same tab.
"""
import json

import streamlit as st
import streamlit.components.v1 as components

from config import AUTH_SESSION_DAYS

NAME = "job_pipeline_auth"


def read():
    """The token the browser sent when this tab connected, or ''."""
    try:
        return st.context.cookies.get(NAME, "")
    except Exception:  # no browser behind this run (tests, scripts)
        return ""


def _script(value, max_age):
    return """<script>
      const page = window.parent;
      const secure = page.location.protocol === 'https:' ? '; Secure' : '';
      page.document.cookie = %s + '=' + %s + '; Path=/; SameSite=Strict; Max-Age=' + %d + secure;
    </script>""" % (json.dumps(NAME), json.dumps(value), max_age)


def write(token):
    components.html(_script(token, AUTH_SESSION_DAYS * 86400), height=0)


def delete():
    components.html(_script("", 0), height=0)
