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
            
            # Robust extraction of the raw query text trapped between markdown code fences
            sql_match = re.search(r"```(?:sql)?\s*(.*?)\s*```", raw_ai_text, re.DOTALL | re.IGNORECASE)
            sql_query = sql_match.group(1).strip() if sql_match else raw_ai_text.strip()
            sql_query = sql_query.rstrip(";")
            
            # Finalize the markdown render of the clean code chunk block
            response_placeholder.markdown(f"**Generated SQL Command:**\n```sql\n{sql_query}\n```")
            
            # =========================================================================
            # EXECUTE LIVE AGAINST LOCAL PARQUET DATA MART
            # =========================================================================
            with st.spinner("Executing query against local data mart..."):
                query_dataframe = con.execute(sql_query).df()
                
                # Render results to UI instantly
                st.dataframe(query_dataframe, use_container_width=True)
                
                # =========================================================================
                # OPTIMIZATION: Robust Stacked Chart Handler for Time-Series Breakdowns
                # =========================================================================
                required_cols = {'received_year', 'received_month', 'service_provider'}
                if required_cols.issubset(query_dataframe.columns):
                    st.markdown("### 📊 Stacked Monthly Breakdown")
                    
                    chart_df = query_dataframe.copy()
                    # Create timeline period index strings ("2026-04")
                    chart_df['Period'] = chart_df['received_year'].astype(str) + '-' + chart_df['received_month'].astype(str).str.zfill(2)
                    
                    # Identify the numeric value columns to stack (look for counts or amounts)
                    val_cols = chart_df.select_dtypes(include=['number']).columns.tolist()
                    # Filter out index and ID fields from being treated as metrics
                    val_cols = [c for c in val_cols if c not in ['received_year', 'received_month', 'claim_item_id', 'claimant_id']]
                    
                    if val_cols:
                        # Standard numeric metric aggregation (e.g. claim count volume)
                        metric_to_plot = val_cols[0]
                        
                        # Check if we are showing the top claim code to improve visual context
                        if 'claim_code' in chart_df.columns:
                            # Append the claim code name onto the legend label strings
                            chart_df['provider_legend'] = chart_df['service_provider'] + " (Code: " + chart_df['claim_code'].astype(str) + ")"
                            legend_col = 'provider_legend'
                        else:
                            legend_col = 'service_provider'
                            
                        pivot_df = chart_df.pivot_table(
                            index='Period', 
                            columns=legend_col, 
                            values=metric_to_plot, 
                            aggfunc='sum'
                        ).fillna(0)
                        
                        st.bar_chart(pivot_df, stack=True, use_container_width=True)
                    else:
                        st.info("The query results contain categorical strings only. To render a graph, ask to include the volumetric counts.")


                    
            # Record execution data boundaries into local browser memory states
            st.session_state.messages.append({
                "role": "assistant", 
                "content": f"Executed SQL: `{sql_query}`", 
                "dataframe": query_dataframe
            })
            
        except requests.exceptions.Timeout:
            st.error("The model took too long to think. Let's try checking your host-level Ollama service layers.")
        except Exception as error_context:
            st.error(f"Operational breakdown encountered: {error_context}")
