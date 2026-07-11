import requests
from bs4 import BeautifulSoup
import pandas as pd
from datetime import datetime
import psycopg2
from psycopg2.extras import execute_values

def extract_books_data(url="http://books.toscrape.com/"):
    print("⏳ Starting extraction...")
    
    # get html content from target url
    response = requests.get(url)
    response.encoding = 'utf-8'
    
    # parse html content
    soup = BeautifulSoup(response.text, 'html.parser')
    
    # find all book cards on the page
    books = soup.find_all('article', class_='product_pod')
    
    extracted_data = []
    
    # loop through books and get title, price and stock info
    for book in books:
        title = book.find('h3').find('a')['title']
        price_text = book.find('p', class_='price_color').text
        availability_text = book.find('p', class_='instock availability').text.strip()
        
        extracted_data.append({
            'title': title,
            'raw_price': price_text,
            'raw_availability': availability_text
        })
        
    print(f"✅ Extracted {len(extracted_data)} books successfully!")
    return extracted_data


def transform_books_data(raw_data):
    print("⏳ Starting transformation...")
    
    # convert raw python list to pandas dataframe
    df = pd.DataFrame(raw_data)
    
    # remove '£' sign and convert price string to float
    df['price'] = df['raw_price'].str.replace('£', '', regex=False).astype(float)
    
    # check if book is in stock and create a boolean column
    df['is_in_stock'] = df['raw_availability'].apply(lambda x: True if 'In stock' in str(x) else False)
    
    # add timestamp to track when data is collected
    df['extracted_at'] = datetime.now()
    
    # drop rows with missing title or price just in case
    df = df.dropna(subset=['title', 'price'])
    
    # select only clean and required columns
    clean_df = df[['title', 'price', 'is_in_stock', 'extracted_at']]
    
    print(f"✅ Transformation complete! Total clean rows: {len(clean_df)}")
    return clean_df


def load_data_to_postgres(df):
    print("⏳ Connecting to Docker PostgreSQL and loading data...")
    
    # db connection parameters (matching our docker run command)
    conn_params = {
        "host": "localhost",
        "port": "5432",
        "database": "etldb",
        "user": "admin",
        "password": "admin123"
    }
    
    # create table query - title is UNIQUE for idempotency
    create_table_query = """
    CREATE TABLE IF NOT EXISTS books (
        id SERIAL PRIMARY KEY,
        title VARCHAR(500) UNIQUE NOT NULL,
        price NUMERIC(10, 2),
        is_in_stock BOOLEAN,
        extracted_at TIMESTAMP
    );
    """
    
    # insert or update query (if title exists, update price and stock instead of duplicate)
    upsert_query = """
    INSERT INTO books (title, price, is_in_stock, extracted_at)
    VALUES %s
    ON CONFLICT (title) DO UPDATE 
    SET price = EXCLUDED.price,
        is_in_stock = EXCLUDED.is_in_stock,
        extracted_at = EXCLUDED.extracted_at;
    """
    
    try:
        # connect to database
        conn = psycopg2.connect(**conn_params)
        cur = conn.cursor()
        
        # create table if it doesn't exist
        cur.execute(create_table_query)
        
        # convert dataframe rows to a list of tuples for fast bulk insertion
        data_tuples = [tuple(x) for x in df.to_numpy()]
        
        # execute bulk upsert
        execute_values(cur, upsert_query, data_tuples)
        
        # save changes to database
        conn.commit()
        
        print(f"✅ Successfully loaded/updated {len(df)} records in PostgreSQL database!")
        
        # close connection
        cur.close()
        conn.close()
        
    except Exception as e:
        print(f"❌ Database error occurred: {e}")


# main entry point to run the full ETL pipeline
if __name__ == "__main__":
    print("=== STARTING ETL PIPELINE ===")
    
    # 1. Extraction
    raw_data = extract_books_data()
    
    # 2. Transformation
    cleaned_df = transform_books_data(raw_data)
    
    # 3. Loading & Idempotency
    load_data_to_postgres(cleaned_df)
    
    print("=== ETL PIPELINE FINISHED SUCCESSFULLY ===")