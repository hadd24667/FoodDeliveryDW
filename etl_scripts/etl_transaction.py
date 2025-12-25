import pandas as pd
import os
from sqlalchemy import text
from db_connection import get_engine
from datetime import datetime

SCHEMA_NAME = "dw"
INPUT_FILE = "../source_data/order_history_kaggle_data.csv"
STAGING_DIR = "../staging_data"
engine = get_engine()

def get_or_create_customer(customer_id, conn):
    """Lấy customer_key hoặc tạo mới"""
    if pd.isna(customer_id) or customer_id == 'nan':
        return None
        
    result = conn.execute(text(f"""
        SELECT customer_key FROM {SCHEMA_NAME}.dim_customer 
        WHERE customer_id = :customer_id
    """), {"customer_id": customer_id}).fetchone()
    
    if result:
        return result[0]
    
    # Tạo customer mới
    conn.execute(text(f"""
        INSERT INTO {SCHEMA_NAME}.dim_customer 
        (customer_id, customer_source, first_seen_date, last_updated, is_active)
        VALUES (:customer_id, 'ORDER', :now, :now, TRUE)
    """), {"customer_id": customer_id, "now": datetime.now()})
    
    result = conn.execute(text(f"""
        SELECT customer_key FROM {SCHEMA_NAME}.dim_customer 
        WHERE customer_id = :customer_id
    """), {"customer_id": customer_id}).fetchone()
    
    return result[0]

def get_or_create_time_key(order_placed_at, conn):
    """Lấy time_key hoặc tạo mới"""
    if pd.isna(order_placed_at):
        return None
    
    # Kiểm tra đã tồn tại chưa
    result = conn.execute(text(f"""
        SELECT time_key FROM {SCHEMA_NAME}.dim_time 
        WHERE order_placed_at = :ts
    """), {"ts": order_placed_at}).fetchone()
    
    if result:
        return result[0]
    
    # Tạo mới
    dt = pd.to_datetime(order_placed_at)
    conn.execute(text(f"""
        INSERT INTO {SCHEMA_NAME}.dim_time 
        (order_placed_at, date, time, day, month, year, weekday)
        VALUES (:ts, :date, :time, :day, :month, :year, :weekday)
    """), {
        "ts": order_placed_at,
        "date": dt.date(),
        "time": dt.time(),
        "day": dt.day,
        "month": dt.month,
        "year": dt.year,
        "weekday": dt.strftime('%A')
    })
    
    result = conn.execute(text(f"""
        SELECT time_key FROM {SCHEMA_NAME}.dim_time 
        WHERE order_placed_at = :ts
    """), {"ts": order_placed_at}).fetchone()
    
    return result[0]

def main():
    print("🚀 Starting ETL: Transaction Source (Orders)")

    # EXTRACT
    if not os.path.exists(INPUT_FILE):
        print(f"❌ File not found: {INPUT_FILE}")
        return

    try:
        df = pd.read_csv(INPUT_FILE)
        print(f"[EXTRACT] Loaded {len(df)} rows from {INPUT_FILE}")
    except Exception as e:
        print(f"❌ Error reading CSV: {e}")
        return

    # TRANSFORM
    try:
        print("\n[TRANSFORM] Cleaning and normalizing data...")

        # Dimension: Restaurant
        dim_restaurant = df[['Restaurant ID', 'Restaurant name', 'Subzone', 'City']].copy()
        dim_restaurant.columns = ['restaurant_id', 'restaurant_name', 'subzone', 'city']

        for c in ['restaurant_name', 'subzone', 'city']:
            dim_restaurant[c] = dim_restaurant[c].astype(str).str.strip()

        dim_restaurant = (
            dim_restaurant
                .sort_values(['restaurant_id', 'restaurant_name'], na_position='last')
                .drop_duplicates(subset=['restaurant_id'], keep='first')
                .reset_index(drop=True)
        )

        # Thêm prefix ORD_ cho customer_id (hash SHA256 có 64 chars)
        valid_mask = df["Customer ID"].notna()
        df.loc[valid_mask, "Customer ID"] = "ORD_" + df.loc[valid_mask, "Customer ID"].astype(str)

        # Parse timestamp
        df['Order Placed At'] = pd.to_datetime(
            df['Order Placed At'], 
            format='%I:%M %p, %B %d %Y', 
            errors='coerce'
        )

        # Fact: Orders
        fact_orders = df.rename(columns={
            'Order ID': 'order_id',
            'Restaurant ID': 'restaurant_id',
            'Customer ID': 'customer_id',
            'Order Placed At': 'order_placed_at',
            'Order Status': 'order_status',
            'Delivery': 'delivery_type',
            'Distance': 'distance',
            'Items in order': 'items_in_order',
            'Instructions': 'instructions',
            'Discount construct': 'discount_construct',
            'Bill subtotal': 'bill_subtotal',
            'Packaging charges': 'packaging_charges',
            'Restaurant discount (Promo)': 'restaurant_discount_promo',
            'Restaurant discount (Flat offs, Freebies & others)': 'restaurant_discount_flat',
            'Gold discount': 'gold_discount',
            'Brand pack discount': 'brand_pack_discount',
            'Total': 'total',
            'Cancellation / Rejection reason': 'cancellation_reason',
            'Restaurant compensation (Cancellation)': 'restaurant_compensation',
            'Restaurant penalty (Rejection)': 'restaurant_penalty',
            'KPT duration (minutes)': 'kpt_duration',
            'Rider wait time (minutes)': 'rider_wait_time',
            'Order Ready Marked': 'order_ready_marked'
        })[[
            'order_id', 'restaurant_id', 'customer_id', 'order_placed_at', 'order_status',
            'delivery_type', 'distance', 'items_in_order', 'instructions', 'discount_construct',
            'bill_subtotal', 'packaging_charges', 'restaurant_discount_promo',
            'restaurant_discount_flat', 'gold_discount', 'brand_pack_discount', 'total',
            'cancellation_reason', 'restaurant_compensation', 'restaurant_penalty',
            'kpt_duration', 'rider_wait_time', 'order_ready_marked'
        ]]

        # Ép numeric
        num_cols = [
            'bill_subtotal','packaging_charges','restaurant_discount_promo','restaurant_discount_flat',
            'gold_discount','brand_pack_discount','total','restaurant_compensation',
            'restaurant_penalty','kpt_duration','rider_wait_time'
        ]
        for c in num_cols:
            fact_orders[c] = pd.to_numeric(fact_orders[c], errors='coerce')

        fact_orders['distance'] = fact_orders['distance'].astype(str)
        fact_orders['items_in_order'] = fact_orders['items_in_order'].astype(str)

        # Loại dòng không có khóa
        fact_orders.dropna(subset=['order_id','restaurant_id','customer_id','order_placed_at'], inplace=True)

        print(f"✅ Transformed: {len(fact_orders)} orders, {len(dim_restaurant)} restaurants")
        print(f"   Customer ID sample: {fact_orders['customer_id'].iloc[0]}")
        print(f"   Customer ID length: {len(fact_orders['customer_id'].iloc[0])}")

    except Exception as e:
        print(f"❌ Transform error: {e}")
        import traceback
        traceback.print_exc()
        return

    # LOAD
    try:
        print("\n[LOAD] Writing to PostgreSQL...")

        # Load dim_restaurant trước
        with engine.begin() as conn:
            for _, row in dim_restaurant.iterrows():
                conn.execute(text(f"""
                    INSERT INTO {SCHEMA_NAME}.dim_restaurant 
                    (restaurant_id, restaurant_name, subzone, city)
                    VALUES (:rid, :name, :sub, :city)
                    ON CONFLICT (restaurant_id) DO UPDATE SET
                        restaurant_name = EXCLUDED.restaurant_name,
                        subzone = EXCLUDED.subzone,
                        city = EXCLUDED.city
                """), {
                    "rid": row['restaurant_id'],
                    "name": row['restaurant_name'],
                    "sub": row['subzone'],
                    "city": row['city']
                })
        
        print(f"✅ Loaded {len(dim_restaurant)} restaurants")

        # Load fact_orders với foreign keys
        with engine.begin() as conn:
            inserted = 0
            for _, row in fact_orders.iterrows():
                try:
                    # Get or create customer
                    customer_key = get_or_create_customer(row['customer_id'], conn)
                    if not customer_key:
                        continue
                    
                    # Get or create time
                    time_key = get_or_create_time_key(row['order_placed_at'], conn)
                    
                    # Insert fact
                    conn.execute(text(f"""
                        INSERT INTO {SCHEMA_NAME}.fact_orders 
                        (order_id, restaurant_id, customer_key, time_key, order_placed_at,
                         order_status, delivery_type, distance, items_in_order, instructions,
                         discount_construct, bill_subtotal, packaging_charges,
                         restaurant_discount_promo, restaurant_discount_flat, gold_discount,
                         brand_pack_discount, total, cancellation_reason, restaurant_compensation,
                         restaurant_penalty, kpt_duration, rider_wait_time, order_ready_marked)
                        VALUES 
                        (:order_id, :restaurant_id, :customer_key, :time_key, :order_placed_at,
                         :order_status, :delivery_type, :distance, :items_in_order, :instructions,
                         :discount_construct, :bill_subtotal, :packaging_charges,
                         :restaurant_discount_promo, :restaurant_discount_flat, :gold_discount,
                         :brand_pack_discount, :total, :cancellation_reason, :restaurant_compensation,
                         :restaurant_penalty, :kpt_duration, :rider_wait_time, :order_ready_marked)
                    """), {
                        "order_id": row['order_id'],
                        "restaurant_id": row['restaurant_id'],
                        "customer_key": customer_key,
                        "time_key": time_key,
                        "order_placed_at": row['order_placed_at'],
                        "order_status": row['order_status'],
                        "delivery_type": row['delivery_type'],
                        "distance": row['distance'],
                        "items_in_order": row['items_in_order'],
                        "instructions": row['instructions'],
                        "discount_construct": row['discount_construct'],
                        "bill_subtotal": row['bill_subtotal'],
                        "packaging_charges": row['packaging_charges'],
                        "restaurant_discount_promo": row['restaurant_discount_promo'],
                        "restaurant_discount_flat": row['restaurant_discount_flat'],
                        "gold_discount": row['gold_discount'],
                        "brand_pack_discount": row['brand_pack_discount'],
                        "total": row['total'],
                        "cancellation_reason": row['cancellation_reason'],
                        "restaurant_compensation": row['restaurant_compensation'],
                        "restaurant_penalty": row['restaurant_penalty'],
                        "kpt_duration": row['kpt_duration'],
                        "rider_wait_time": row['rider_wait_time'],
                        "order_ready_marked": row['order_ready_marked']
                    })
                    inserted += 1
                    
                    if inserted % 1000 == 0:
                        print(f"   Loaded {inserted} orders...")
                        
                except Exception as e:
                    print(f"⚠️  Error loading order {row['order_id']}: {e}")
                    continue

        print(f"\n✅ Loaded {inserted} orders successfully!")

    except Exception as e:
        print(f"❌ Load error: {e}")
        import traceback
        traceback.print_exc()
        return

    print("\n🎯 ETL for Orders completed successfully!\n")


if __name__ == "__main__":
    main()