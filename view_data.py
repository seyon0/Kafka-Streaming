from deltalake import DeltaTable
import pandas as pd
import os
import sys

# Setup paths
script_dir = os.path.dirname(os.path.abspath(__file__))
table_path = os.path.join(script_dir, "data", "weather_delta_table")

def check_table():
    if not os.path.exists(table_path) or not os.listdir(table_path):
        print("\n" + "!"*60)
        print("⚠️  TABLE STATUS: NOT INITIALIZED YET")
        print("!"*60)
        print(f"The path '{table_path}' exists but no data has been saved.")
        print("\nThe 'storage_consumer' waits for 10 records or 30 seconds before writing.")
        print("Please ensure the Producer and Storage Consumer are running.")
        print("="*60)
        return False
    return True

if __name__ == "__main__":
    if check_table():
        try:
            # Load the delta table
            dt = DeltaTable(table_path)
            
            # Convert to a pandas DataFrame
            df = dt.to_pandas()
            
            if df.empty:
                print("Table is currently empty.")
            else:
                # Display basic information
                print("\n" + "="*60)
                print("📁 WEATHER DATA STORAGE (DELTA TABLE)")
                print("="*60)
                print(f"Total Records Stored: {len(df)}")
                print(f"Last Partition: {df['date'].max() if 'date' in df else 'N/A'}")
                
                print("\n--- Recent Records ---")
                cols = [c for c in ['city', 'temperature', 'humidity', 'conditions', 'timestamp'] if c in df.columns]
                print(df.tail(10)[cols])
                
                print("\n--- Storage Statistics ---")
                stats_cols = [c for c in ['temperature', 'humidity', 'wind_speed'] if c in df.columns]
                print(df[stats_cols].describe().loc[['mean', 'min', 'max']])
                
                print("="*60 + "\n")
                
        except Exception as e:
            print(f"Error reading Delta table: {e}")
            print("This usually happens if the first batch hasn't been committed yet.")
