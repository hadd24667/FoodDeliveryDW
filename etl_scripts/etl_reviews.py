import pandas as pd
from textblob import TextBlob
from sqlalchemy import text
from db_connection import get_engine
from datetime import datetime

INPUT_FILE = "../source_data/Reviews.csv"
SCHEMA_NAME = "dw"

engine = get_engine()

def get_sentiment(text_input):
    try:
        return TextBlob(text_input).sentiment.polarity
    except:
        return 0

def get_or_create_reviewer(reviewer_id, user_id, conn):
    """Lấy reviewer_key hoặc tạo mới, link tới customer nếu có"""
    # Kiểm tra reviewer đã tồn tại chưa
    result = conn.execute(text(f"""
        SELECT reviewer_key FROM {SCHEMA_NAME}.dim_reviewer 
        WHERE reviewer_id = :reviewer_id
    """), {"reviewer_id": reviewer_id}).fetchone()
    
    if result:
        return result[0]
    
    # Tìm customer_key từ user_id
    customer_id = f'CUS_PROFILE_{user_id}'  # hoặc format khác tùy data
    customer_key = conn.execute(text(f"""
        SELECT customer_key FROM {SCHEMA_NAME}.dim_customer 
        WHERE customer_id = :customer_id
    """), {"customer_id": customer_id}).fetchone()
    
    # Tạo reviewer mới
    if customer_key:
        conn.execute(text(f"""
            INSERT INTO {SCHEMA_NAME}.dim_reviewer 
            (reviewer_id, customer_key, first_seen_date, is_active)
            VALUES (:reviewer_id, :customer_key, :now, TRUE)
        """), {
            "reviewer_id": reviewer_id,
            "customer_key": customer_key[0],
            "now": datetime.now()
        })
    else:
        # Tạo reviewer không có customer link
        conn.execute(text(f"""
            INSERT INTO {SCHEMA_NAME}.dim_reviewer 
            (reviewer_id, first_seen_date, is_active)
            VALUES (:reviewer_id, :now, TRUE)
        """), {
            "reviewer_id": reviewer_id,
            "now": datetime.now()
        })
    
    # Lấy key vừa tạo
    result = conn.execute(text(f"""
        SELECT reviewer_key FROM {SCHEMA_NAME}.dim_reviewer 
        WHERE reviewer_id = :reviewer_id
    """), {"reviewer_id": reviewer_id}).fetchone()
    
    return result[0]

def main():
    print("🚀 Starting ETL: Reviews Fact")

    # Extract
    try:
        df = pd.read_csv(INPUT_FILE, encoding='latin1')
        print(f"[EXTRACT] Loaded {len(df)} rows from {INPUT_FILE}")
    except FileNotFoundError:
        print(f"❌ File not found: {INPUT_FILE}")
        return
    except Exception as e:
        print(f"❌ Error reading CSV: {e}")
        return

    # Transform
    df = df[['UserId', 'Score', 'Time', 'Summary']].drop_duplicates()
    df.dropna(subset=['UserId', 'Score', 'Summary'], inplace=True)
    
    df['reviewer_id'] = 'REV_' + df['UserId'].astype(str)
    df['user_id'] = df['UserId'].astype(str)
    df['sentiment_score'] = df['Summary'].astype(str).apply(get_sentiment)
    
    # Rename columns
    df = df.rename(columns={
        'Score': 'score',
        'Time': 'time',
        'Summary': 'summary'
    })

    df = df[['reviewer_id', 'user_id', 'score', 'time', 'summary', 'sentiment_score']]

    df.to_csv("../staging_data/fact_reviews_preview.csv", index=False)
    print("💾 Exported preview: staging_data/fact_reviews_preview.csv")

    # Load
    try:
        print("\n[LOAD] Writing reviews to PostgreSQL...")
        
        with engine.begin() as conn:
            inserted = 0
            for _, row in df.iterrows():
                try:
                    # Get or create reviewer
                    reviewer_key = get_or_create_reviewer(
                        row['reviewer_id'], 
                        row['user_id'], 
                        conn
                    )
                    
                    # Insert fact
                    conn.execute(text(f"""
                        INSERT INTO {SCHEMA_NAME}.fact_reviews 
                        (reviewer_key, score, time, summary, sentiment_score, created_at)
                        VALUES 
                        (:reviewer_key, :score, :time, :summary, :sentiment_score, :created_at)
                    """), {
                        "reviewer_key": reviewer_key,
                        "score": int(row['score']),
                        "time": str(row['time']),
                        "summary": row['summary'],
                        "sentiment_score": float(row['sentiment_score']),
                        "created_at": datetime.now()
                    })
                    inserted += 1
                    
                    if inserted % 10000 == 0:
                        print(f"   Loaded {inserted} reviews...")
                        
                except Exception as e:
                    print(f"⚠️  Error loading review: {e}")
                    continue
        
        print(f"✅ Loaded {inserted} rows into fact_reviews")
        
    except Exception as e:
        print(f"❌ Load error: {e}")
        import traceback
        traceback.print_exc()

    print("🎯 Reviews ETL completed.\n")

if __name__ == "__main__":
    main()