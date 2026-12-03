import re
import yaml
import json
import os
import requests
import duckdb
import streamlit as st
import streamlit_authenticator as stauth
import altair as alt

# ==========================================
# 1. LOAD CONFIGURATIONS
# ==========================================

# Load your primary application config file
with open("/config/config.yaml", "r", encoding="utf-8") as f:
    config = yaml.safe_load(f)

# Load your separate credentials file cleanly
with open("/credentials/config.yaml", "r", encoding="utf-8") as f:
    credentials = yaml.safe_load(f)

# Combine them for streamlit-authenticator
config['credentials'] = credentials

authenticator = stauth.Authenticate(
    config['credentials'],
    config['cookie']['name'],
    config['cookie']['key'],
    config['cookie']['expiry_days']
)

authenticator.login() 

if st.session_state["authentication_status"] == False:
    st.error('Username/password is incorrect')
    st.stop()
elif st.session_state["authentication_status"] == None:
    st.warning('Please enter your username and password')
    st.stop()

authenticator.logout('Logout', 'sidebar')

# ==========================================
# 2. APPLICATION INITIALIZATION & CONFIG
# ==========================================

st.title("🤖 Iceberg Data Lakehouse Chatbot")

# Route pointers to internal container mounts and external host dependencies
AWS_ACCOUNT_ID = os.environ.get("AWS_ACCOUNT_ID", "447871798548")
AWS_REGION = os.environ.get("AWS_REGION", "us-west-2")
OLLAMA_HOST = f'{os.environ.get("OLLAMA_HOST", "http://docker.internal")}:{os.environ.get("OLLAMA_HOST_PORT", "80")}'

# Automatically append the generation API path cleanly
OLLAMA_ENDPOINT = f"{OLLAMA_HOST.rstrip('/')}/api/chat"

# 🧠 TARGET YOUR CUSTOM HOST-LEVEL BAKED BRAIN
AI_MODEL_BRAIN = "qwen-duckdb"

@st.cache_resource
def get_lakehouse_connection():
    """
    Opens the persistent local DuckDB file in read-only mode.
    """
    DB_FILE_PATH = "/data/lakehouse.duckdb"
    
    if not os.path.exists(DB_FILE_PATH):
        st.warning(f"Database file not found at {DB_FILE_PATH}. Initializing empty session...")
        return duckdb.connect(database=":memory:")
    
    # ⚡ LIGHTNING FAST LOCAL READ
    con = duckdb.connect(database=DB_FILE_PATH, read_only=True)

    # Tell DuckDB to automatically search inside your specific gold schema
    try:
        con.execute("SET search_path='main.wellrithms_dev_gold,main,pg_catalog';")
        print("DuckDB global fallback search_path established successfully.")
    except Exception as path_err:
        print(f"Failed to set global database search path: {path_err}")
        
    return con

con = get_lakehouse_connection() 

# ==========================================
# 3. INTERACTIVE CHAT ENGINE INTERFACE
# ==========================================
if "messages" not in st.session_state:
    st.session_state.messages = []

# Display conversation histories over open WebSocket streams
for message in st.session_state.messages:
    with st.chat_message(message["role"]):
        st.markdown(message["content"])

# Capture live user inputs
if user_query := st.chat_input("Ask your lakehouse database a question..."):
    
    with st.chat_message("user"):
        st.markdown(user_query)

    # Append the new user message FIRST so it's included in the slice
    st.session_state.messages.append({"role": "user", "content": user_query})

    with st.chat_message("assistant"):
        response_placeholder = st.empty()

        # 2. Keep only the last 6 messages (~3 turns) to stay safely inside your 4096 token VRAM budget
        recent_messages = [
            {"role": m["role"], "content": m["content"]}
            for m in st.session_state.messages[-6:]
        ]

        payload = {
            "model": AI_MODEL_BRAIN,
            "messages": recent_messages,
            "stream": True,
            "options": {
                "num_gpu": -1,
                "num_ctx": 4096
            }
        }

        try:
            res = requests.post(OLLAMA_ENDPOINT, json=payload, timeout=(10, 300), stream=True)
            res.raise_for_status()

            raw_ai_text = ""
            for line in res.iter_lines():
                if line:
                    chunk = json.loads(line.decode('utf-8'))
                    # 3. Note: /api/chat nests the token inside ["message"]["content"]
                    token = chunk.get("message", {}).get("content", "")
                    raw_ai_text += token
                    response_placeholder.markdown(raw_ai_text + "▌")

            # =========================================================================
            # 1. EXTRACT SQL AND OPTIONAL ALTAIR CHART CODE
            # =========================================================================
            sql_match = re.search(r"```sql\s*(.*?)\s*```", raw_ai_text, re.DOTALL | re.IGNORECASE)
            py_match = re.search(r"```python\s*(.*?)\s*```", raw_ai_text, re.DOTALL | re.IGNORECASE)

            sql_query = sql_match.group(1).strip().rstrip(";") if sql_match else raw_ai_text.strip().rstrip(";")
            chart_code = py_match.group(1).strip() if py_match else None

            # Display the clean SQL command in the UI
            response_placeholder.markdown(f"**Generated SQL Command:**\n```sql\n{sql_query}\n```")

            # =========================================================================
            # 2. EXECUTE QUERY & RENDER TABLE
            # =========================================================================
            with st.spinner("Running query against lakehouse.duckdb..."):
                query_dataframe = con.execute(sql_query).df()
                st.dataframe(query_dataframe, use_container_width=True)

            # =========================================================================
            # 3. EXECUTE DYNAMIC ALTAIR CHART CODE
            # =========================================================================
            if chart_code and not query_dataframe.empty:
                try:
                    # Pass a controlled namespace containing df, alt, and st
                    exec_globals = {"df": query_dataframe, "alt": alt, "st": st}
                    exec(chart_code, exec_globals)
                except Exception as chart_err:
                    st.warning(f"Chart rendering skipped due to code issue: {chart_err}")
                    with st.expander("View Generated Chart Code"):
                        st.code(chart_code, language="python")

            st.session_state.messages.append({
                "role": "assistant", 
                "content": raw_ai_text
            })
            
        except requests.exceptions.Timeout:
            st.error("The model took too long to think. Let's try checking your host-level Ollama service layers.")
        except Exception as error_context:
            st.error(f"Operational breakdown encountered: {error_context}")
