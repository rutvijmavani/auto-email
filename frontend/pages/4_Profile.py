"""
frontend/pages/4_Profile.py — your profile: name, contact, work authorization and sponsorship answers,
work and education history, the other answers the autofill has saved, and your resume.
What you save here is kept in your account. Until the extension is switched over to it (design doc
section 14.8), the extension still fills from the answers on your own computer, so the page says so.
"""
import os
import sys

import pandas as pd
import streamlit as st

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))
from frontend.auth_gate import require_sign_in  # noqa: E402
from user_profile import service  # noqa: E402
from user_profile.fields import LISTS, SECTIONS  # noqa: E402

st.set_page_config(page_title="Profile", page_icon="👤", layout="centered")
user = require_sign_in()
profile = service.read(user["id"])

YESNO = ["", "yes", "no"]


def _field(key, label, kind):
    value = str(profile.get(key, ""))
    if kind == "yesno":
        options = YESNO if value in YESNO else YESNO + [value]
        return st.selectbox(label, options, index=options.index(value), key="f_" + key,
                            format_func=lambda v: v or "Not answered")
    return st.text_input(label, value, key="f_" + key)


def _list_editor(key, title, columns):
    st.subheader(title)
    rows = profile.get(key) or []
    frame = pd.DataFrame(rows, columns=columns).fillna("").astype(str)
    edited = st.data_editor(frame, num_rows="dynamic", use_container_width=True, key="l_" + key)
    rows = edited.fillna("").to_dict("records")   # a cell never filled in is blank, not "None"
    return [{c: str(r[c]) for c in columns} for r in rows if any(str(v).strip() for v in r.values())]


st.title("Your profile")
st.caption("Your answers are saved in your account. For now the autofill extension still fills "
           "applications from the answers kept on your own computer, so a change made here does not "
           "reach the fill until the extension is switched over to your account.")

with st.form("profile"):
    changes = {}
    for title, fields in SECTIONS:
        st.subheader(title)
        for key, label, kind in fields:
            value = _field(key, label, kind).strip()
            if value or key in profile:
                changes[key] = value
    for key, title, columns in LISTS:
        rows = _list_editor(key, title, columns)
        if rows or key in profile:   # an untouched empty list adds no key, yet an existing one can be cleared
            changes[key] = rows

    questions = [k for k in profile if service.is_question_key(k)]
    if questions:
        st.subheader("Other answers saved from applications")
        texts = service.question_texts(questions)
        for key in questions:
            changes[key] = st.text_input(texts.get(key, key), str(profile[key]), key="f_" + key).strip()

    saved = st.form_submit_button("Save profile", type="primary")

refresh = False   # the form above was drawn from the old profile; draw it again from the saved one, but only
                  # after the resume widgets below exist, so an upload chosen but not yet saved is kept
if saved:
    if service.save(user["id"], changes):
        st.session_state["profile_saved"] = True
        refresh = True
    else:
        st.success("Nothing changed.")
elif st.session_state.pop("profile_saved", False):
    st.success("Profile saved.")

st.divider()
st.subheader("Resume")
stored = service.read_resume(user["id"])   # one read: the line below and the download are the same resume
if stored:
    st.write("Saved: **%s** (%d KB, uploaded %s)" % (stored["filename"], max(1, stored["size_bytes"] // 1024),
                                                      stored["uploaded_at"].strftime("%Y-%m-%d")))
    st.download_button("Download", stored["data"], file_name=stored["filename"], mime=stored["content_type"])
else:
    st.write("No resume saved yet.")
upload = st.file_uploader("Upload a new resume (replaces the saved one)", type=None, key="resume_upload")
if upload is not None and st.button("Save resume"):
    try:
        service.save_resume(user["id"], upload.name, upload.type, upload.getvalue())
        st.success("Resume saved.")
        st.rerun()
    except service.ProfileError as e:
        st.error(str(e))

if refresh:
    st.rerun()
