import re
import yaml
import json
import os
import requests
import duckdb
import streamlit as st
import streamlit_authenticator as stauth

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
OLLAMA_ENDPOINT = f"{OLLAMA_HOST.rstrip('/')}/api/generate"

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
        if "dataframe" in message:
            st.dataframe(message["dataframe"])

# Capture live user inputs
if user_query := st.chat_input("Ask your lakehouse database a question..."):
    
    with st.chat_message("user"):
        st.markdown(user_query)
    st.session_state.messages.append({"role": "user", "content": user_query})

    # Trigger thinking/inference UI blocks
    with st.chat_message("assistant"):
        response_placeholder = st.empty()
        
        # Sleek, streamlined payload leveraging the host-baked system instructions
        payload = {
            "model": AI_MODEL_BRAIN,
            "prompt": user_query,
            "stream": True,
            "options": {
                "num_gpu": -1  # Keep it locked strictly to your RTX 3060 VRAM
            }
        }
        
        try:
            res = requests.post(OLLAMA_ENDPOINT, json=payload, timeout=(10, 300), stream=True)
            res.raise_for_status()
            
            # Stream the token generation live to the dashboard UI
            raw_ai_text = ""
            for line in res.iter_lines():
                if line:
                    chunk = json.loads(line.decode('utf-8'))
                    token = chunk.get("response", "")
                    raw_ai_text += token
                    response_placeholder.markdown(raw_ai_text + "▌")
            
            # =========================================================================
            # DYNAMIC CHART ROUTING & METADATA PARSING
            # =========================================================================
            # 1. Parse out the hidden chart strategy metadata token
            chart_strategy = "NONE"
            if "[CHART:" in raw_ai_text:
                meta_match = re.search(r"\[CHART:\s*(\w+)\]", raw_ai_text)
                if meta_match:
                    chart_strategy = meta_match.group(1)
                # Strip the technical token out so it doesn't look messy in the chat UI
                clean_ui_text = re.sub(r"\[CHART:\s*\w+\]", "", raw_ai_text).strip()
            else:
                clean_ui_text = raw_ai_text

            # 2. Extract clean SQL from the markdown code fence block
            sql_match = re.search(r"```(?:sql)?\s*(.*?)\s*```", clean_ui_text, re.DOTALL | re.IGNORECASE)
            sql_query = sql_match.group(1).strip() if sql_match else clean_ui_text.strip()
            sql_query = sql_query.rstrip(";")

            # Display the final clean SQL command window interface
            response_placeholder.markdown(f"**Generated SQL Command:**\n```sql\n{sql_query}\n```")

            # 3. Singular, optimized query execution sequence against local data mart
            with st.spinner("Running query against lakehouse.duckdb..."):
                query_dataframe = con.execute(sql_query).df()
                
                # Render the core data table interface once
                st.dataframe(query_dataframe, use_container_width=True)

            # 4. Adaptive UI Visualizer Routing
            if query_dataframe.empty:
                st.info("Query returned 0 rows. Skipping visualization options.")
            
            elif chart_strategy == "STACKED_TIME_SERIES" and {'received_year', 'received_month'}.issubset(query_dataframe.columns):
                st.markdown("### 📊 Stacked Monthly Breakdown")
                chart_df = query_dataframe.copy()
                chart_df['Period'] = chart_df['received_year'].astype(str) + '-' + chart_df['received_month'].astype(str).str.zfill(2)
                
                # Dynamically choose the first metric column that isn't a timeline key or text block
                metric_cols = chart_df.select_dtypes(include=['number']).columns.tolist()
                metric_cols = [c for c in metric_cols if c not in ['received_year', 'received_month', 'claim_item_id', 'claimant_id']]
                
                # Determine what our categorical tracking legend should look like
                legend_col = 'service_provider' if 'service_provider' in chart_df.columns else (
                             'claim_code' if 'claim_code' in chart_df.columns else chart_df.columns[0])
                
                if metric_cols:
                    pivot_df = chart_df.pivot_table(index='Period', columns=legend_col, values=metric_cols[0], aggfunc='sum').fillna(0)
                    st.bar_chart(pivot_df, stack=True, use_container_width=True)

            elif chart_strategy == "BAR_DISTRIBUTION" and len(query_dataframe) > 0:
                st.markdown("### 📊 Comparative Analysis")
                # Grab the first text column for the labels and the first numeric column for the metric values
                text_cols = query_dataframe.select_dtypes(include=['object']).columns.tolist()
                num_cols = query_dataframe.select_dtypes(include=['number']).columns.tolist()
                num_cols = [c for c in num_cols if c not in ['received_year', 'received_month', 'claim_item_id', 'claimant_id']]
                
                if text_cols and num_cols:
                    chart_df = query_dataframe.set_index(text_cols[0])
                    st.bar_chart(chart_df[num_cols[0]], use_container_width=True)

            elif chart_strategy == "METRIC_SUMMARY" and len(query_dataframe) == 1:
                st.markdown("### 📈 Key Performance Metrics")
                num_cols = query_dataframe.select_dtypes(include=['number']).columns.tolist()
                if num_cols:
                    # Render clean, massive KPI dashboard callout indicators
                    cols = st.columns(len(num_cols))
                    for idx, col in enumerate(num_cols):
                        val = query_dataframe[col].iloc[0]
                        # Clean currency string formatting if dealing with dollar amounts
                        fmt_val = f"${val:,.2f}" if "amount" in col or "charge" in col else f"{val:,}"
                        cols[idx].metric(label=col.replace("_", " ").title(), value=fmt_val)

            else:
                # Fallback path if no visualization strategy is suitable or needed
                pass
                
            # Only store the clean UI conversation text block in state
            st.session_state.messages.append({
                "role": "assistant", 
                "content": clean_ui_text
            })
            
        except requests.exceptions.Timeout:
            st.error("The model took too long to think. Let's try checking your host-level Ollama service layers.")
        except Exception as error_context:
            st.error(f"Operational breakdown encountered: {error_context}")
