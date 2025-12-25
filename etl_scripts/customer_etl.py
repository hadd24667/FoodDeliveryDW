import pandas as pd
from sqlalchemy import text
from db_connection import get_engine
from datetime import datetime

SCHEMA_NAME = "dw"
INPUT_FILE = "../source_data/customers.csv"

engine = get_engine()

def main():
    print("🚀 Starting ETL: Customer Dimension (Master)")

    # EXTRACT
    try:
        df = pd.read_csv(INPUT_FILE)
        print(f"[EXTRACT] Loaded {len(df)} rows from {INPUT_FILE}")
    except FileNotFoundError:
        print(f"❌ File not found: {INPUT_FILE}")
        return
    except Exception as e:
        print(f"❌ Error reading CSV: {e}")
        return

    # TRANSFORM
    # Chuẩn hóa tên cột
    df.rename(columns={
        'Age': 'age',
        'Gender': 'gender',
        'Marital Status': 'marital_status',
        'Occupation': 'occupation',
        'Educational Qualifications': 'education',
        'Family size': 'family_size',
        'Frequently used Medium': 'medium_used',
        'Frequently ordered Meal category ': 'meal_category',
        'Perference': 'preference',
        'Restaurnat Rating': 'restaurant_rating',
        'Delivery Rating': 'delivery_rating',
        'No. of orders placed': 'orders_placed',
        'Delivery Time': 'delivery_time',
        'Order Value': 'order_value',
        'Ease and convenient': 'ease_convenience',
        'Self Cooking': 'self_cooking',
        'Health Concern': 'health_concern',
        'Late Delivery': 'late_delivery',
        'Poor Hygiene': 'poor_hygiene',
        'Bad past experience': 'bad_experience',
        'More Offers and Discount': 'more_offers_discount',
        'Maximum wait time': 'max_wait_time',
        'Influence of rating': 'influence_of_rating'
    }, inplace=True)

    # Tạo customer_id
    df['customer_id'] = 'CUS_PROFILE_' + (df.index + 1).astype(str)
    df['customer_source'] = 'PROFILE'

    # Ép numeric an toàn
    numeric_cols = [
        'age', 'family_size', 'restaurant_rating', 'delivery_rating',
        'orders_placed', 'order_value', 'delivery_time'
    ]
    for c in numeric_cols:
        df[c] = pd.to_numeric(df[c], errors='coerce')

    # Map thang đo đồng ý → số (1-5)
    scale_map = {
        'Strongly agree': 5, 'Agree': 4, 'Neutral': 3,
        'Disagree': 2, 'Strongly disagree': 1
    }
    for col in ['ease_convenience', 'health_concern', 'bad_experience', 'more_offers_discount']:
        df[col] = df[col].map(scale_map).fillna(3)

    # Boolean chuẩn
    for col in ['self_cooking', 'late_delivery', 'poor_hygiene']:
        df[col] = df[col].apply(lambda x: str(x).strip().lower() in ['yes', 'true', '1'])

    # Loại bỏ dòng không đủ thông tin
    df.dropna(subset=['age', 'family_size', 'restaurant_rating', 'delivery_rating', 
                      'orders_placed', 'order_value'], inplace=True)

    # Ép về int cho các cột INT (trừ order_value - giữ là float vì sẽ cast sang BIGINT)
    int_cols = ['age', 'family_size', 'restaurant_rating', 'delivery_rating', 'orders_placed']
    for c in int_cols:
        df[c] = df[c].astype(int)
    
    # order_value giữ float, sẽ convert sang BIGINT khi insert
    df['order_value'] = df['order_value'].fillna(0).astype('int64')  # pandas int64
    
    # delivery_time cũng để int
    df['delivery_time'] = df['delivery_time'].fillna(0).astype(int)

    # Metadata
    df['first_seen_date'] = datetime.now()
    df['last_updated'] = datetime.now()
    df['is_active'] = True

    # Select columns theo schema mới
    columns_order = [
        'customer_id', 'customer_source',
        'age', 'gender', 'marital_status', 'occupation', 'education', 'family_size',
        'restaurant_rating', 'delivery_rating', 'orders_placed', 'delivery_time', 'order_value',
        'medium_used', 'meal_category', 'preference', 'max_wait_time', 'influence_of_rating',
        'ease_convenience', 'health_concern', 'bad_experience', 'more_offers_discount',
        'self_cooking', 'late_delivery', 'poor_hygiene',
        'first_seen_date', 'last_updated', 'is_active'
    ]
    
    df = df[columns_order]

    # Export preview
    df.to_csv("../staging_data/dim_customer_preview.csv", index=False)
    print("💾 Exported preview: staging_data/dim_customer_preview.csv")

    # LOAD
    try:
        # UPSERT logic
        with engine.begin() as conn:
            inserted = 0
            updated = 0
            
            for _, row in df.iterrows():
                # Check if exists
                exists = conn.execute(text(f"""
                    SELECT customer_key FROM {SCHEMA_NAME}.dim_customer 
                    WHERE customer_id = :customer_id
                """), {"customer_id": row['customer_id']}).fetchone()
                
                if exists:
                    # Update
                    conn.execute(text(f"""
                        UPDATE {SCHEMA_NAME}.dim_customer SET
                            age = :age,
                            gender = :gender,
                            marital_status = :marital_status,
                            occupation = :occupation,
                            education = :education,
                            family_size = :family_size,
                            restaurant_rating = :restaurant_rating,
                            delivery_rating = :delivery_rating,
                            orders_placed = :orders_placed,
                            delivery_time = :delivery_time,
                            order_value = :order_value,
                            last_updated = :last_updated
                        WHERE customer_id = :customer_id
                    """), {
                        "customer_id": row['customer_id'],
                        "age": int(row['age']),
                        "gender": row['gender'],
                        "marital_status": row['marital_status'],
                        "occupation": row['occupation'],
                        "education": row['education'],
                        "family_size": int(row['family_size']),
                        "restaurant_rating": int(row['restaurant_rating']),
                        "delivery_rating": int(row['delivery_rating']),
                        "orders_placed": int(row['orders_placed']),
                        "delivery_time": int(row['delivery_time']),
                        "order_value": int(row['order_value']),
                        "last_updated": row['last_updated']
                    })
                    updated += 1
                else:
                    # Insert
                    conn.execute(text(f"""
                        INSERT INTO {SCHEMA_NAME}.dim_customer 
                        (customer_id, customer_source, age, gender, marital_status, occupation, 
                         education, family_size, restaurant_rating, delivery_rating, orders_placed, 
                         delivery_time, order_value, medium_used, meal_category, preference, 
                         max_wait_time, influence_of_rating, ease_convenience, health_concern, 
                         bad_experience, more_offers_discount, self_cooking, late_delivery, 
                         poor_hygiene, first_seen_date, last_updated, is_active)
                        VALUES 
                        (:customer_id, :customer_source, :age, :gender, :marital_status, :occupation,
                         :education, :family_size, :restaurant_rating, :delivery_rating, :orders_placed,
                         :delivery_time, :order_value, :medium_used, :meal_category, :preference,
                         :max_wait_time, :influence_of_rating, :ease_convenience, :health_concern,
                         :bad_experience, :more_offers_discount, :self_cooking, :late_delivery,
                         :poor_hygiene, :first_seen_date, :last_updated, :is_active)
                    """), {
                        "customer_id": row['customer_id'],
                        "customer_source": row['customer_source'],
                        "age": int(row['age']),
                        "gender": row['gender'],
                        "marital_status": row['marital_status'],
                        "occupation": row['occupation'],
                        "education": row['education'],
                        "family_size": int(row['family_size']),
                        "restaurant_rating": int(row['restaurant_rating']),
                        "delivery_rating": int(row['delivery_rating']),
                        "orders_placed": int(row['orders_placed']),
                        "delivery_time": int(row['delivery_time']),
                        "order_value": int(row['order_value']),
                        "medium_used": row['medium_used'],
                        "meal_category": row['meal_category'],
                        "preference": row['preference'],
                        "max_wait_time": row['max_wait_time'],
                        "influence_of_rating": row['influence_of_rating'],
                        "ease_convenience": int(row['ease_convenience']),
                        "health_concern": int(row['health_concern']),
                        "bad_experience": int(row['bad_experience']),
                        "more_offers_discount": int(row['more_offers_discount']),
                        "self_cooking": bool(row['self_cooking']),
                        "late_delivery": bool(row['late_delivery']),
                        "poor_hygiene": bool(row['poor_hygiene']),
                        "first_seen_date": row['first_seen_date'],
                        "last_updated": row['last_updated'],
                        "is_active": bool(row['is_active'])
                    })
                    inserted += 1
        
        print(f"✅ Inserted {inserted} customers, Updated {updated} customers")
        
    except Exception as e:
        print(f"❌ Load error: {e}")
        import traceback
        traceback.print_exc()
        return

    print("🎯 Customer ETL completed.\n")

if __name__ == "__main__":
    main()