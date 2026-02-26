import pandas as pd
import os

print("=== DEBUG INFO START ===")
print("Current folder:", os.getcwd())
print("\nFiles in this folder:")
print(os.listdir('.'))

file_path = 'production_sensor_data.csv'

if os.path.exists(file_path):
    print("YES! production_sensor_data.csv found!")
    
    df = pd.read_csv(file_path)
    print("File loaded successfully!")
    print("Total rows:", len(df))
    print("Columns:", list(df.columns))
    
    # Create data folder
    os.makedirs('../data', exist_ok=True)
    
    # Split into 5 test files
    chunk_size = len(df) // 5
    for i in range(5):
        start = i * chunk_size
        end = start + chunk_size if i < 4 else len(df)
        chunk = df.iloc[start:end]
        chunk.to_csv(f'../data/sensor_data_part_{i+1}.csv', index=False)
    
    print("\nSUCCESS! 5 test files created in data/ folder")
    print("Now ready for the main pipeline!")
else:
    print("File not found. Make sure the name is exactly 'production_sensor_data.csv'")

print("=== DEBUG INFO END ===")