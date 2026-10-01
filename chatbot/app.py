import streamlit as st
import duckdb
import requests
import json
import os

# ==========================================
# 1. APPLICATION INITIALIZATION & CONFIG
# ==========================================
st.set_page_config(page_title="Self-Serve Cloud Analytics Bot", layout="wide")
st.title("🤖 Iceberg Data Lakehouse Chatbot")

# Route pointers to internal container mounts and external host dependencies
AWS_ACCOUNT_ID = os.environ.get("AWS_ACCOUNT_ID", "447871798548")  # Replace with yours
AWS_REGION = os.environ.get("AWS_REGION", "us-west-2")
S3_LAKEHOUSE_BUCKET = os.environ.get("S3_LAKEHOUSE_BUCKET", "wellrithms")
# ◀️ CRITICAL FIX: Ensure 'host.docker.internal' and port '11434' are hardcoded or parsed completely
OLLAMA_HOST = f'{os.environ.get("OLLAMA_HOST", "http://docker.internal")}:{os.environ.get("OLLAMA_HOST_PORT", "80")}'

# Automatically append the generation API path cleanly
OLLAMA_ENDPOINT = f"{OLLAMA_HOST.rstrip('/')}/api/generate"
AI_MODEL_BRAIN = "qwen2.5-coder:7b"

@st.cache_resource
def get_lakehouse_connection():
    """
    Spins up an in-memory local DuckDB connection, downloads the cloud wrappers, 
    and hooks directly into the remote AWS Glue Iceberg Catalog.
    """
    # 1. Start the bare-metal database connection instance
    con = duckdb.connect(
        database=":memory:", 
        config={
            "extension_directory": "/opt/duckdb/extensions",
            "allow_unsigned_extensions": "true" 
        }
    )
    
    # 2. FORCE LOAD binary modules directly from disk into active runtime memory
    try:
        con.execute("LOAD aws;")
        con.execute("LOAD httpfs;")
        con.execute("LOAD iceberg;") # This registers the "ICEBERG" storage type handler
    except Exception as ext_err:
        st.error(f"Failed to load pre-cached extensions from disk: {ext_err}")
        return con
    
    # 3. Create your AWS credential chain secret
    try:
        con.execute("CREATE OR REPLACE SECRET aws_secret (TYPE s3, PROVIDER credential_chain);")
    except Exception as secret_err:
        st.error(f"AWS Secret engine declaration failure: {secret_err}")
    
    # # 4. NOW ATTACH - Once the engine formally knows what an "ICEBERG" database type means
    # try:
    #     con.execute(f"""
    #         ATTACH '{AWS_ACCOUNT_ID}' AS ice_lake (
    #             TYPE ICEBERG, 
    #             ENDPOINT_TYPE 'glue'
    #         );
    #     """)
    # except Exception as attach_err:
    #     st.error(f"Failed to attach cloud Iceberg Lakehouse: {attach_err}")
        
    return con

con = get_lakehouse_connection() 

# ==========================================
# 2. DYNAMIC SYSTEM PROMPTING VIA ICEBERG
# ==========================================
def generate_lakehouse_context(db_connection):
    """
    Queries the information_schema of the mounted cloud Iceberg data lake,
    automatically grabbing actual data-mart column attributes for our model system context.
    """
    try:
        # Dynamically discover all user tables inside your specific data mart catalog namespace
        tables = db_connection.execute(
            "SELECT table_name FROM ice_lake.information_schema.tables WHERE table_schema = 'analytics_marts'"
        ).fetchall()
        
        context_string = "You are an expert Data Analytics SQL Generator. You output ONLY executable DuckDB SQL syntax.\n"
        context_string += "The available remote Iceberg database tables and column schemas are listed below:\n\n"
        
        for t in tables:
            t_name = t[0]
            context_string += f"### Table: ice_lake.analytics_marts.{t_name}\nColumns:\n"
            
            # Extract names and exact types to prevent type-casting mismatch faults in text-to-SQL logic
            columns = db_connection.execute(
                f"SELECT column_name, data_type FROM ice_lake.information_schema.columns "
                f"WHERE table_schema = 'analytics_marts' AND table_name = '{t_name}'"
            ).fetchall()
            
            for col in columns:
                context_string += f" - {col[0]} ({col[1]})\n"
            context_string += "\n"
            
        return context_string
    except Exception:
        # Fallback mechanism if no remote tables exist yet during initial pipeline runs
        return "Database catalog is currently empty. Please notify the engineer to run Airflow/dbt ELT schedules."

# Prepare our core LLM instruction set
SYSTEM_PROMPT = generate_lakehouse_context(con)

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
if user_query := st.chat_input("Ask your lakehouse database a question... (e.g., 'What were top 5 products by margin last week?')"):
    
    with st.chat_message("user"):
        st.markdown(user_query)
    st.session_state.messages.append({"role": "user", "content": user_query})

    # Trigger thinking/inference UI blocks
    with st.chat_message("assistant"):
        response_placeholder = st.empty()
        
        # Craft payload instructions for our host-level Ollama daemon
        full_llm_prompt = f"{SYSTEM_PROMPT}\nUser Question: {user_query}\n\nProvide the raw executable SQL statement wrapped in markdown code syntax block."
        
                # Craft payload instructions for our host-level Ollama daemon
        full_llm_prompt = f"{SYSTEM_PROMPT}\nUser Question: {user_query}\n\nProvide the raw executable SQL statement wrapped in markdown code syntax block."
        
        payload = {
            "model": AI_MODEL_BRAIN,
            "prompt": full_llm_prompt,
            # =========================================================================
            # OPTIMIZATION 1: Enable native text streaming
            # =========================================================================
            "stream": True 
        }
        
        try:
            # OPTIMIZATION 2: Set connect timeout to 10s and read timeout to 300s (5 minutes)
            # This gives Qwen2.5-Coder plenty of time to process your Iceberg schemas
            res = requests.post(OLLAMA_ENDPOINT, json=payload, timeout=(10, 300), stream=True)
            res.raise_for_status()
            
            # Use Streamlit's built-in streaming container to show the model thinking live
            raw_ai_text = ""
            for line in res.iter_lines():
                if line:
                    chunk = json.loads(line.decode('utf-8'))
                    token = chunk.get("response", "")
                    raw_ai_text += token
                    response_placeholder.markdown(raw_ai_text + "▌")
            
            # Clean up the final output string to extract raw query lines safely
            sql_query = raw_ai_text.split("```sql")[-1].split("```")[0].strip() if "```sql" in raw_ai_text else raw_ai_text.strip()
            response_placeholder.markdown(f"**Generated SQL Command:**\n```sql\n{sql_query}\n```")
            
            # =========================================================================
            # EXECUTE LIVE AGAINST AWS S3 COLUMNS VIA DUCKDB
            # =========================================================================
            with st.spinner("Streaming matching Parquet bytes down from S3 Iceberg..."):
                query_dataframe = con.execute(sql_query).df()
                
                # Render results to UI instantly
                st.dataframe(query_dataframe)
                
                # If quantitative indicators exist, offer automatic visualization components
                numeric_cols = query_dataframe.select_dtypes(include=['number']).columns.tolist()
                if len(numeric_cols) >= 1 and len(query_dataframe) > 0:
                    st.bar_chart(data=query_dataframe, y=numeric_cols)
                    
            # Record execution data boundaries into local browser memory states
            st.session_state.messages.append({
                "role": "assistant", 
                "content": f"Executed SQL: `{sql_query}`", 
                "dataframe": query_dataframe
            })
            
        except requests.exceptions.Timeout:
            st.error("The model took too long to think. Let's try optimizing the prompt or increasing the timeout further.")
        except Exception as error_context:
            st.error(f"Operational breakdown encountered: {error_context}")

