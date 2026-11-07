import streamlit as st
import streamlit_authenticator as stauth
import duckdb
import requests
import json
import os
import yaml  # Import standard PyYAML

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
# 1. APPLICATION INITIALIZATION & CONFIG
# ==========================================

st.title("🤖 Iceberg Data Lakehouse Chatbot")

# Route pointers to internal container mounts and external host dependencies
AWS_ACCOUNT_ID = os.environ.get("AWS_ACCOUNT_ID", "447871798548")  # Replace with yours
AWS_REGION = os.environ.get("AWS_REGION", "us-west-2")
# S3_LAKEHOUSE_BUCKET = os.environ.get("S3_LAKEHOUSE_BUCKET", "wellrithms")
OLLAMA_HOST = f'{os.environ.get("OLLAMA_HOST", "http://docker.internal")}:{os.environ.get("OLLAMA_HOST_PORT", "80")}'

# Automatically append the generation API path cleanly
OLLAMA_ENDPOINT = f"{OLLAMA_HOST.rstrip('/')}/api/generate"

AI_MODEL_BRAIN = "qwen2.5-coder:7b"

@st.cache_resource
def get_lakehouse_connection():
    """
    Opens the persistent local DuckDB file in read-only mode.
    Since Airflow fully materializes the data locally, this container
    requires ZERO AWS credentials, secrets, or cloud extensions.
    """
    DB_FILE_PATH = "/data/lakehouse.duckdb"
    # CHATBOT_EXT_DIR = os.environ.get("DUCKDB_EXTENSIONS_DIR", "/data/extensions")
    
    # Safe fallback if Airflow hasn't completed its initial run yet
    if not os.path.exists(DB_FILE_PATH):
        st.warning(f"Database file not found at {DB_FILE_PATH}. Initializing empty session...")
        return duckdb.connect(database=":memory:")
    
    # ⚡ LIGHTNING FAST LOCAL READ
    con = duckdb.connect(
        database=DB_FILE_PATH, 
        read_only=True, 
        # config={
        #     "extension_directory": CHATBOT_EXT_DIR,
        #     "allow_unsigned_extensions": "true" 
        # }
    )

    # 🧠 THE BULLETPROOF FALLBACK FIX:
    # Tell DuckDB to automatically search inside your specific gold schema
    # whenever a query omits the schema prefix (e.g. FROM gold_fact_claim_items_current)
    try:
        # Syntax maps: 'system_default_catalog.target_schema'
        con.execute("SET search_path='main.wellrithms_dev_gold,main,pg_catalog';")
        print("DuckDB global fallback search_path established successfully.")
    except Exception as path_err:
        print(f"Failed to set global database search path: {path_err}")
    
    # 🧠 ONLY load iceberg if you are querying the native file metadata, 
    # but even this is optional if you aren't doing direct cloud attachments.
    # try:
    #     con.execute("LOAD iceberg;") 
    # except Exception:
    #     pass
        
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
            "SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema like '%gold'"
        ).fetchall()
        
         # 🧠 THE FIX: Give the AI strict, unavoidable rules on how to write the SQL
        context_string = "You are an expert Data Analytics SQL Generator. You output ONLY raw executable DuckDB SQL syntax.\n"
        context_string += "CRITICAL RULE: You must ALWAYS include the schema name before the table name (e.g., schema_name.table_name).\n"
        context_string += "NEVER write a plain table name without its schema prefix. Even if the user omits the schema in their question, you must find it in the list below and add it.\n"
        context_string += "The available schemas, tables, and column blueprints are listed below:\n\n"
        
        for t in tables:
            t_schema = t[0]
            t_name = t[1]
            context_string += f"### Table: {t_schema}.{t_name}\nColumns:\n"
            
            # Extract names and exact types to prevent type-casting mismatch faults in text-to-SQL logic
            columns = db_connection.execute(
                f"SELECT column_name, data_type FROM information_schema.columns "
                f"WHERE table_schema = '{t_schema}' AND table_name = '{t_name}'"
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
            "stream": True,
            "system": (
                "You are an expert data engineer specialized strictly in DuckDB SQL syntax. "
                "When generating SQL commands, always adhere to DuckDB-specific idioms: "
                "1. To list tables or inspect schemas, prefer using shorthand commands like 'SHOW TABLES FROM <schema>' or 'DESCRIBE <table_name>'. "
                "2. If querying 'information_schema.tables', remember that the column name for the schema filter is 'table_schema', NOT 'schema_name'. "
                "3. Output ONLY the raw SQL code block without conversational filler."
            )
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
            sql_query = raw_ai_text
            if "```" in sql_query:
                # Split by markdown blocks and grab the content inside
                # This safely handles ```sql, ```SQL, or plain ```
                sql_query = sql_query.split("```")[-2]
                # Strip out any lingering language tag if left behind on line 1
                if sql_query.lower().startswith("sql"):
                    sql_query = sql_query[3:].strip()
            else:
                sql_query = sql_query.strip()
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

