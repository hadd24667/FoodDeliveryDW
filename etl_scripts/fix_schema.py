"""
Script sửa lỗi schema và thiết lập foreign keys đúng cho Data Warehouse
Chạy script này TRƯỚC KHI chạy main_etl.py
"""

from sqlalchemy import text
from db_connection import get_engine

engine = get_engine()

def fix_schema():
    print("🔧 Fixing Data Warehouse Schema...")
    
    try:
        with engine.begin() as conn:
            # Drop tất cả tables để tạo lại từ đầu
            print("🗑️  Dropping existing tables...")
            conn.execute(text("""
                DROP TABLE IF EXISTS dw.fact_reviews CASCADE;
                DROP TABLE IF EXISTS dw.dim_reviewer CASCADE;
                DROP TABLE IF EXISTS dw.fact_orders CASCADE;
                DROP TABLE IF EXISTS dw.fact_app_events CASCADE;
                DROP TABLE IF EXISTS dw.dim_time CASCADE;
                DROP TABLE IF EXISTS dw.dim_customer_orders CASCADE;
                DROP TABLE IF EXISTS dw.dim_restaurant CASCADE;
                DROP TABLE IF EXISTS dw.dim_product CASCADE;
                DROP TABLE IF EXISTS dw.dim_date CASCADE;
                DROP TABLE IF EXISTS dw.dim_customer CASCADE;
            """))
            
            print("✅ Dropped all tables")
            
            # Tạo lại schema đúng
            print("\n📐 Creating corrected schema...")
            
            # 1. DIM_CUSTOMER (master dimension)
            conn.execute(text("""
                CREATE TABLE dw.dim_customer (
                    customer_key SERIAL PRIMARY KEY,
                    customer_id VARCHAR(150) UNIQUE NOT NULL,
                    customer_source VARCHAR(20),
                    age INT,
                    gender VARCHAR(20),
                    marital_status VARCHAR(50),
                    occupation VARCHAR(100),
                    education VARCHAR(100),
                    family_size INT,
                    restaurant_rating INT,
                    delivery_rating INT,
                    orders_placed INT,
                    delivery_time INT,
                    order_value BIGINT,  -- Đổi từ INT sang BIGINT
                    medium_used VARCHAR(100),
                    meal_category VARCHAR(100),
                    preference VARCHAR(100),
                    max_wait_time VARCHAR(50),
                    influence_of_rating VARCHAR(50),
                    ease_convenience INT,
                    health_concern INT,
                    bad_experience INT,
                    more_offers_discount INT,
                    self_cooking BOOLEAN,
                    late_delivery BOOLEAN,
                    poor_hygiene BOOLEAN,
                    first_seen_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    is_active BOOLEAN DEFAULT TRUE
                );
                
                CREATE INDEX idx_customer_source ON dw.dim_customer(customer_source);
                CREATE INDEX idx_customer_id ON dw.dim_customer(customer_id);
            """))
            print("✅ Created dim_customer")
            
            # 2. DIM_RESTAURANT
            conn.execute(text("""
                CREATE TABLE dw.dim_restaurant (
                    restaurant_id VARCHAR(100) PRIMARY KEY,  -- Tăng từ 50
                    restaurant_name VARCHAR(300),  -- Tăng từ 200
                    subzone VARCHAR(200),  -- Tăng từ 100
                    city VARCHAR(200)  -- Tăng từ 100
                );
                
                CREATE INDEX idx_restaurant_city ON dw.dim_restaurant(city);
            """))
            print("✅ Created dim_restaurant")
            
            # 3. DIM_TIME
            conn.execute(text("""
                CREATE TABLE dw.dim_time (
                    time_key SERIAL PRIMARY KEY,
                    order_placed_at TIMESTAMP,
                    date DATE,
                    time TIME,
                    day INT,
                    month INT,
                    year INT,
                    weekday VARCHAR(20)
                );
                
                CREATE INDEX idx_time_date ON dw.dim_time(date);
                CREATE INDEX idx_time_year_month ON dw.dim_time(year, month);
            """))
            print("✅ Created dim_time")
            
            # 4. DIM_DATE
            conn.execute(text("""
                CREATE TABLE dw.dim_date (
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
                
                CREATE INDEX idx_date_full ON dw.dim_date(full_date);
                CREATE INDEX idx_date_year_month ON dw.dim_date(year, month);
            """))
            print("✅ Created dim_date")
            
            # 5. DIM_PRODUCT
            conn.execute(text("""
                CREATE TABLE dw.dim_product (
                    product_key SERIAL PRIMARY KEY,
                    product_id VARCHAR(150) UNIQUE NOT NULL,
                    product_name VARCHAR(300),
                    product_category VARCHAR(200),
                    first_seen_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    is_active BOOLEAN DEFAULT TRUE
                );
                
                CREATE INDEX idx_product_id ON dw.dim_product(product_id);
                CREATE INDEX idx_product_category ON dw.dim_product(product_category);
            """))
            print("✅ Created dim_product")
            
            # 6. DIM_REVIEWER (cho Reviews)
            conn.execute(text("""
                CREATE TABLE dw.dim_reviewer (
                    reviewer_key SERIAL PRIMARY KEY,
                    reviewer_id VARCHAR(150) UNIQUE NOT NULL,
                    customer_key INT REFERENCES dw.dim_customer(customer_key),
                    first_seen_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    is_active BOOLEAN DEFAULT TRUE
                );
                
                CREATE INDEX idx_reviewer_id ON dw.dim_reviewer(reviewer_id);
                CREATE INDEX idx_reviewer_customer ON dw.dim_reviewer(customer_key);
            """))
            print("✅ Created dim_reviewer")
            
            # 7. FACT_ORDERS
            conn.execute(text("""
                CREATE TABLE dw.fact_orders (
                    order_id VARCHAR(150) PRIMARY KEY,
                    restaurant_id VARCHAR(100) REFERENCES dw.dim_restaurant(restaurant_id),
                    customer_key INT REFERENCES dw.dim_customer(customer_key),
                    time_key INT REFERENCES dw.dim_time(time_key),
                    order_placed_at TIMESTAMP,
                    order_status VARCHAR(100),
                    delivery_type VARCHAR(100),
                    distance TEXT,
                    items_in_order TEXT,
                    instructions TEXT,
                    discount_construct TEXT,
                    bill_subtotal DECIMAL(10,2),
                    packaging_charges DECIMAL(10,2),
                    restaurant_discount_promo DECIMAL(10,2),
                    restaurant_discount_flat DECIMAL(10,2),
                    gold_discount DECIMAL(10,2),
                    brand_pack_discount DECIMAL(10,2),
                    total DECIMAL(10,2),
                    cancellation_reason TEXT,
                    restaurant_compensation DECIMAL(10,2),
                    restaurant_penalty DECIMAL(10,2),
                    kpt_duration DECIMAL(10,2),
                    rider_wait_time DECIMAL(10,2),
                    order_ready_marked VARCHAR(100)
                );
                
                CREATE INDEX idx_orders_customer ON dw.fact_orders(customer_key);
                CREATE INDEX idx_orders_restaurant ON dw.fact_orders(restaurant_id);
                CREATE INDEX idx_orders_time ON dw.fact_orders(time_key);
                CREATE INDEX idx_orders_date ON dw.fact_orders(order_placed_at);
                CREATE INDEX idx_orders_status ON dw.fact_orders(order_status);
            """))
            print("✅ Created fact_orders")
            
            # 8. FACT_REVIEWS
            conn.execute(text("""
                CREATE TABLE dw.fact_reviews (
                    review_key SERIAL PRIMARY KEY,
                    reviewer_key INT REFERENCES dw.dim_reviewer(reviewer_key),
                    score INT,
                    time VARCHAR(50),
                    summary TEXT,
                    sentiment_score FLOAT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                
                CREATE INDEX idx_reviews_reviewer ON dw.fact_reviews(reviewer_key);
                CREATE INDEX idx_reviews_score ON dw.fact_reviews(score);
                CREATE INDEX idx_reviews_time ON dw.fact_reviews(time);
            """))
            print("✅ Created fact_reviews")
            
            # 9. FACT_APP_EVENTS
            conn.execute(text("""
                CREATE TABLE dw.fact_app_events (
                    event_key BIGSERIAL PRIMARY KEY,
                    customer_key INT REFERENCES dw.dim_customer(customer_key),
                    product_key INT REFERENCES dw.dim_product(product_key),
                    date_key INT REFERENCES dw.dim_date(date_key),
                    session_id VARCHAR(150),
                    event_id VARCHAR(150),
                    event_timestamp TIMESTAMP,
                    event_name VARCHAR(100),
                    amount DECIMAL(10,2),
                    quantity INT,
                    outcome VARCHAR(100),
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                
                CREATE INDEX idx_events_customer ON dw.fact_app_events(customer_key);
                CREATE INDEX idx_events_product ON dw.fact_app_events(product_key);
                CREATE INDEX idx_events_date ON dw.fact_app_events(date_key);
                CREATE INDEX idx_events_session ON dw.fact_app_events(session_id);
                CREATE INDEX idx_events_name ON dw.fact_app_events(event_name);
            """))
            print("✅ Created fact_app_events")
            
            print("\n✅ Schema fixed successfully!")
            print("\n📋 Summary of changes:")
            print("   • Increased ALL ID fields to VARCHAR(150) for hash support")
            print("   • Increased VARCHAR sizes for long text fields")
            print("   • Changed order_value to BIGINT in dim_customer")
            print("   • Created dim_reviewer with foreign key to dim_customer")
            print("   • Fixed fact_reviews to use reviewer_key instead of reviewer_id")
            print("   • Added proper foreign keys between all tables")
            print("   • Added indexes for better query performance")
            
    except Exception as e:
        print(f"❌ Error fixing schema: {e}")
        import traceback
        traceback.print_exc()
        return False
    
    return True

if __name__ == "__main__":
    success = fix_schema()
    if success:
        print("\n🎯 Schema ready! Now you can run: python main_etl.py")
    else:
        print("\n❌ Schema fix failed!")