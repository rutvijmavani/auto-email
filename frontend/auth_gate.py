"""
frontend/auth_gate.py — sign-in for the Streamlit pages, using the same accounts as the extension.

Call require_sign_in() right after st.set_page_config on every page. It shows the sign-in / sign-up
form and stops the page until someone is signed in. Pass role="admin" for an admin-only page.
"""
import os
import sys

import streamlit as st

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from auth import service  # noqa: E402
from frontend import auth_cookie  # noqa: E402

_TOKEN = "auth_token"
_COOKIE_TODO = "auth_cookie_todo"   # "write" or "delete": done on the next run, after the rerun
_SIGNED_OUT = "auth_signed_out"     # this tab signed out: the cookie it connected with is stale, ignore it


def _current_user():
    """The signed-in user. A new tab (or a refresh) has no session token yet, so it takes the one in the cookie."""
    if _TOKEN not in st.session_state and not st.session_state.get(_SIGNED_OUT):
        cookie = auth_cookie.read()
        if cookie:
            st.session_state[_TOKEN] = cookie
    return service.user_for_token(st.session_state.get(_TOKEN))


def _start(result):
    st.session_state[_TOKEN] = result["token"]
    st.session_state[_SIGNED_OUT] = False
    st.session_state[_COOKIE_TODO] = "write"
    st.rerun()


def _apply_cookie_change():
    todo = st.session_state.pop(_COOKIE_TODO, None)
    if todo == "write":
        auth_cookie.write(st.session_state[_TOKEN])
    elif todo == "delete":
        auth_cookie.delete()


def _form():
    st.title("Sign in")
    sign_in_tab, sign_up_tab = st.tabs(["Sign in", "Create account"])
    with sign_in_tab, st.form("sign_in"):
        email = st.text_input("Email")
        password = st.text_input("Password", type="password")
        if st.form_submit_button("Sign in"):
            try:
                _start(service.sign_in(email, password))
            except service.AuthError as e:
                st.error(str(e))
    with sign_up_tab, st.form("sign_up"):
        name = st.text_input("Name")
        email = st.text_input("Email", key="sign_up_email")
        password = st.text_input("Password", type="password", key="sign_up_password")
        if st.form_submit_button("Create account"):
            try:
                _start(service.sign_up(email, name, password))
            except service.AuthError as e:
                st.error(str(e))


def has_role(role):
    """True while this tab is signed in with that role. For a fragment: its reruns do not run the page,
    so the page's require_sign_in() does not cover them."""
    user = _current_user()
    return user is not None and user["role"] == role


def require_sign_in(role=None):
    """Returns the signed-in user as {id, email, name, role}. Stops the page if there is none, or the role is wrong."""
    user = _current_user()
    _apply_cookie_change()
    if user is None:
        st.session_state.pop(_TOKEN, None)
        _form()
        st.stop()
    with st.sidebar:
        st.caption("Signed in as %s (%s)" % (user["name"], user["role"]))
        if st.button("Sign out"):
            service.sign_out(st.session_state.pop(_TOKEN, None))
            st.session_state[_SIGNED_OUT] = True
            st.session_state[_COOKIE_TODO] = "delete"
            st.rerun()
    if role is not None and user["role"] != role:
        st.error("This page is for the %s role." % role)
        st.stop()
    return user
