import pandas as pd
import pyodbc

class ETLPipeline:
    def __init__(self, server, database):
        self.cnxn_string = (
            f"DRIVER={{ODBC Driver 17 for SQL Server}};"
            f"SERVER={server};DATABASE={database};Trusted_Connection=yes;"
        )
        self.cnxn = None

   # Conexion a sql server
    def connect(self):
        try:
            self.cnxn = pyodbc.connect(self.cnxn_string)
            print("Conexión a la base de datos exitosa.")
        except pyodbc.Error as ex:
            print(f"Error al conectar: {ex}")
            self.cnxn = None
    
    #cierra la conexion
    def close(self):
        if self.cnxn:
            self.cnxn.close()
            print("Conexión cerrada.")
   
    #Empieza el proceso ETL
    def extract(self, file_path):
        try:
            df = pd.read_csv(file_path)
            print(f"Archivo '{file_path}' leído ({len(df)} registros).")
            return df
        except Exception as e:
            print(f"Error leyendo {file_path}: {e}")
            return pd.DataFrame()
     #Transformacion de la data
    def transform(self, df):
        if df.empty:
            return df

        df.drop_duplicates(inplace=True)
        df.dropna(how="all", inplace=True)

        for col in df.columns:
            if "fecha" in col.lower() or "date" in col.lower():
                df[col] = pd.to_datetime(df[col], errors="coerce").dt.strftime('%Y-%m-%d')

        for col in df.select_dtypes(include='object').columns:
            df[col] = df[col].astype(str).str.strip()

        print("Transformación completada.")
        return df
    
    #Carado de los datos a la db
    def load(self, df, table_name):
        if df.empty:
            print(f"No hay datos para cargar en {table_name}.")
            return

        cursor = self.cnxn.cursor()

      
        cursor.execute(f"alter table {table_name} nocheck constraint all")
        self.cnxn.commit()

        columns = ", ".join(df.columns)
        placeholders = ", ".join(["?" for _ in df.columns])
        query = f"INSERT INTO {table_name} ({columns}) VALUES ({placeholders})"

        success = 0
        for row in df.itertuples(index=False, name=None):
            try:
                cursor.execute(query, row)
                success += 1
            except Exception as e:
                print(f"Ignorado fila por error: {e}")
                continue

        self.cnxn.commit()

        # Reactivar FK
        cursor.execute(f"alter table {table_name} check constraint all")
        self.cnxn.commit()

        cursor.close()
        print(f"{success} registros insertados en {table_name}.")

    def run(self, file_table_map):
        self.connect()
        if not self.cnxn:
            return

        for table, file in file_table_map.items():
            print(f"\n--- Procesando {table} ---")
            df = self.extract(file)
            df = self.transform(df)
            self.load(df, table)

        self.close()


if __name__ == "__main__":
    pipeline = ETLPipeline(
        server="DESKTOP-U4QNHFK\\SQLDEVELOPER22",
        database="OpinionesVentasProducts"
    )
                    
    file_table_map = {
        "clients": r"C:\Users\LENOVO\OneDrive\Documentos\CSV\clients.csv",
        "products": r"C:\Users\LENOVO\OneDrive\Documentos\CSV\products.csv",
        "fuente_datos": r"C:\Users\LENOVO\OneDrive\Documentos\CSV\fuente_datos.csv",
        "social_comments": r"C:\Users\LENOVO\OneDrive\Documentos\CSV\social_comments.csv",
        "surveys_part1": r"C:\Users\LENOVO\OneDrive\Documentos\CSV\surveys_part1.csv",
        "web_reviews": r"C:\Users\LENOVO\OneDrive\Documentos\CSV\web_reviews.csv"
    }

    pipeline.run(file_table_map)






