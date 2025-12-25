import pandas as pd
from sqlalchemy import text
from db_connection import get_engine
from datetime import datetime

INPUT_FILE = "../source_data/ecommerce_clickstream_transactions.csv"
SCHEMA_NAME = "dw"

engine = get_engine()

def get_or_create_customer(customer_id, conn):
    """Lấy customer_key hoặc tạo mới nếu chưa có"""
    result = conn.execute(text(f"""
        SELECT customer_key FROM {SCHEMA_NAME}.dim_customer 
        WHERE customer_id = :customer_id
    """), {"customer_id": customer_id}).fetchone()
    
    if result:
        return result[0]
    
    # Tạo customer mới với thông tin tối thiểu
    conn.execute(text(f"""
        INSERT INTO {SCHEMA_NAME}.dim_customer 
        (customer_id, customer_source, first_seen_date, last_updated, is_active)
        VALUES (:customer_id, 'EVENT', :now, :now, TRUE)
    """), {"customer_id": customer_id, "now": datetime.now()})
    
    result = conn.execute(text(f"""
        SELECT customer_key FROM {SCHEMA_NAME}.dim_customer 
        WHERE customer_id = :customer_id
    """), {"customer_id": customer_id}).fetchone()
    
    return result[0]

def get_or_create_product(product_id, conn):
    """Lấy product_key hoặc tạo mới"""
    if pd.isna(product_id) or product_id == 'nan':
        return None
        
    result = conn.execute(text(f"""
        SELECT product_key FROM {SCHEMA_NAME}.dim_product 
        WHERE product_id = :product_id
    """), {"product_id": product_id}).fetchone()
    
    if result:
        return result[0]
    
    conn.execute(text(f"""
        INSERT INTO {SCHEMA_NAME}.dim_product 
        (product_id, first_seen_date, last_updated, is_active)
        VALUES (:product_id, :now, :now, TRUE)
    """), {"product_id": product_id, "now": datetime.now()})
    
    result = conn.execute(text(f"""
        SELECT product_key FROM {SCHEMA_NAME}.dim_product 
        WHERE product_id = :product_id
    """), {"product_id": product_id}).fetchone()
    
    return result[0]

def get_date_key(timestamp):
    """Tạo date_key từ timestamp"""
    if pd.isna(timestamp):
        return None
    try:
        dt = pd.to_datetime(timestamp)
        return int(dt.strftime('%Y%m%d'))
    except:
        return None

def main():
    print("🚀 Starting ETL: App Events Fact")

    # ==========================================
    # EXTRACT
    # ==========================================
    try:
        df = pd.read_csv(INPUT_FILE)
        print(f"[EXTRACT] Loaded {len(df)} rows from {INPUT_FILE}")
    except FileNotFoundError:
        print(f"❌ File not found: {INPUT_FILE}")
        return
    except Exception as e:
        print(f"❌ Error reading CSV: {e}")
        return

    # ==========================================
    # TRANSFORM
    # ==========================================
    try:
        # Tạo customer_id
        df['customer_id'] = 'CUS_EVENT_' + df['UserID'].astype(str)

        # Parse timestamp
        df['event_timestamp'] = pd.to_datetime(df['Timestamp'], errors='coerce')
        df['date_key'] = df['event_timestamp'].apply(get_date_key)

        # Tạo event_id unique
        df['event_id'] = 'EVT_' + (df.index + 1).astype(str)

        # Chuẩn hóa dữ liệu
        df['SessionID'] = pd.to_numeric(df['SessionID'], errors='coerce')
        df['Amount'] = pd.to_numeric(df['Amount'], errors='coerce').fillna(0)

        # Clean product_id
        df['ProductID'] = df['ProductID'].astype(str).str.strip()
        df.loc[df['ProductID'] == 'nan', 'ProductID'] = None

        # Clean event names
        df['EventType'] = df['EventType'].astype(str).str.strip()
        df['Outcome'] = df['Outcome'].astype(str).str.strip()
        df.loc[df['Outcome'] == 'nan', 'Outcome'] = None

        # Rename columns
        fact_events = df.rename(columns={
            'SessionID': 'session_id',
            'EventType': 'event_name',
            'ProductID': 'product_id',
            'Amount': 'amount',
            'Outcome': 'outcome'
        })

        # Select final columns
        fact_events = fact_events[[
            'customer_id', 'product_id', 'session_id', 'event_id',
            'event_timestamp', 'date_key', 'event_name', 'amount', 'outcome'
        ]]

        # Loại bỏ dòng thiếu thông tin quan trọng
        fact_events.dropna(subset=['customer_id', 'event_timestamp'], inplace=True)

        # Export preview
        fact_events.to_csv("../staging_data/fact_app_events_preview.csv", index=False)
        print("💾 Exported preview: staging_data/fact_app_events_preview.csv")

        print(f"✅ Transformed: {len(fact_events)} event rows")

    except Exception as e:
        print(f"❌ Transform error: {e}")
        import traceback
        traceback.print_exc()
        return

    # ==========================================
    # LOAD
    # ==========================================
    try:
        # Tạo bảng nếu chưa tồn tại
        with engine.begin() as conn:
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS dw.dim_customer (
                    customer_key SERIAL PRIMARY KEY,
                    customer_id VARCHAR(100) UNIQUE NOT NULL,
                    customer_source VARCHAR(20),
                    first_seen_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    is_active BOOLEAN DEFAULT TRUE
                );

                CREATE TABLE IF NOT EXISTS dw.dim_product (
                    product_key SERIAL PRIMARY KEY,
                    product_id VARCHAR(100) UNIQUE NOT NULL,
                    product_name VARCHAR(200),
                    product_category VARCHAR(100),
                    first_seen_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    is_active BOOLEAN DEFAULT TRUE
                );

                CREATE TABLE IF NOT EXISTS dw.dim_date (
                    date_key INT PRIMARY KEY,
                    full_date DATE NOT NULL,
                    day_of_week INT,
                    day_name VARCHAR(10),
                    day_of_month INT,
                    month INT,
                    month_name VARCHAR(10),
                    quarter INT,
                    year INT,
                    is_weekend BOOLEAN
                );

                CREATE TABLE IF NOT EXISTS dw.fact_app_events (
                    event_key BIGSERIAL PRIMARY KEY,
                    customer_key INT REFERENCES dw.dim_customer(customer_key),
                    product_key INT REFERENCES dw.dim_product(product_key),
                    date_key INT REFERENCES dw.dim_date(date_key),
                    session_id VARCHAR(100),
                    event_id VARCHAR(100),
                    event_timestamp TIMESTAMP,
                    event_name VARCHAR(100),
                    amount DECIMAL(10,2),
                    quantity INT,
                    outcome VARCHAR(100),
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );

                CREATE INDEX IF NOT EXISTS idx_events_customer ON dw.fact_app_events(customer_key);
                CREATE INDEX IF NOT EXISTS idx_events_product ON dw.fact_app_events(product_key);
                CREATE INDEX IF NOT EXISTS idx_events_date ON dw.fact_app_events(date_key);
                CREATE INDEX IF NOT EXISTS idx_events_session ON dw.fact_app_events(session_id);
            """))

        # Load fact_app_events với foreign keys
        with engine.begin() as conn:
            inserted = 0
            for _, row in fact_events.iterrows():
                try:
                    # Get or create customer
                    customer_key = get_or_create_customer(row['customer_id'], conn)
                    
                    # Get or create product
                    product_key = get_or_create_product(row['product_id'], conn)

                    # Populate dim_date if needed
                    if not pd.isna(row['date_key']) and not pd.isna(row['event_timestamp']):
                        conn.execute(text(f"""
                            INSERT INTO {SCHEMA_NAME}.dim_date 
                            (date_key, full_date, day_of_week, day_name, day_of_month, 
                             month, month_name, quarter, year, is_weekend)
                            VALUES 
                            (:date_key, :full_date, :day_of_week, :day_name, :day_of_month,
                             :month, :month_name, :quarter, :year, :is_weekend)
                            ON CONFLICT (date_key) DO NOTHING
                        """), {
                            "date_key": row['date_key'],
                            "full_date": row['event_timestamp'].date(),
                            "day_of_week": row['event_timestamp'].dayofweek,
                            "day_name": row['event_timestamp'].strftime('%A'),
                            "day_of_month": row['event_timestamp'].day,
                            "month": row['event_timestamp'].month,
                            "month_name": row['event_timestamp'].strftime('%B'),
                            "quarter": (row['event_timestamp'].month - 1) // 3 + 1,
                            "year": row['event_timestamp'].year,
                            "is_weekend": row['event_timestamp'].dayofweek >= 5
                        })

                    # Insert fact
                    conn.execute(text(f"""
                        INSERT INTO {SCHEMA_NAME}.fact_app_events 
                        (customer_key, product_key, date_key, session_id, event_id,
                         event_timestamp, event_name, amount, outcome, created_at)
                        VALUES 
                        (:customer_key, :product_key, :date_key, :session_id, :event_id,
                         :event_timestamp, :event_name, :amount, :outcome, :created_at)
                    """), {
                        "customer_key": customer_key,
                        "product_key": product_key,
                        "date_key": row['date_key'],
                        "session_id": str(row['session_id']) if not pd.isna(row['session_id']) else None,
                        "event_id": row['event_id'],
                        "event_timestamp": row['event_timestamp'],
                        "event_name": row['event_name'],
                        "amount": float(row['amount']),
                        "outcome": row['outcome'],
                        "created_at": datetime.now()
                    })
                    inserted += 1
                    
                except Exception as e:
                    print(f"⚠️  Error loading event {row['event_id']}: {e}")
                    continue

        print(f"✅ Loaded {inserted} rows into fact_app_events")

    except Exception as e:
        print(f"❌ Load error: {e}")
        import traceback
        traceback.print_exc()
        return

    print("🎯 App Events ETL completed.\n")

if __name__ == "__main__":
    main()