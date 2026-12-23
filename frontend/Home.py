import os
import sys

import streamlit as st

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from frontend.auth_gate import require_sign_in

st.set_page_config(page_title="Job Pipeline", page_icon="🔍", layout="wide")
require_sign_in()

st.title("🔍 Job Pipeline")
st.markdown("Use the sidebar to navigate between pages.")

col1, col2, col3 = st.columns(3)
col1.page_link("pages/1_Jobs.py",      label="📋 Jobs",      icon="📋")
col2.page_link("pages/2_Companies.py", label="🏢 Companies", icon="🏢")
col3.page_link("pages/3_Discover.py",  label="🔎 Discover",  icon="🔎")
