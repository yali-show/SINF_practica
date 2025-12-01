import sys
import os

# Agregamos carpetas al path para importar módulos
sys.path.append('cassandra_app')
sys.path.append('mongodb')

# IMPORTAMOS LOS MÓDULOS UNIFICADOS
from cassandra_app.cityride_cassandra import CassandraCityRideModel, CassandraDataLoader, CassandraQueries
from mongodb.cityride_mongo import MongoDBCityRideModel, MongoDBDataLoader, MongoDBQueries

def main():
    print("="*60)
    print("PRÁCTICA 1 - CITYRIDE: SISTEMAS DE INFORMACIÓN 2025")
    print("="*60)

    data_dir = "data/"

    # ==========================================
    # CASSANDRA
    # ==========================================
    print("\n" + "-"*20 + " CASSANDRA " + "-"*20)
    try:
        # 1. Conexión y Modelo
        cass_model = CassandraCityRideModel(['cassandra']) # 'cassandra' es el nombre del host en Docker
        cass_model.create_keyspace()
        cass_model.create_tables()

        # 2. Carga de datos
        cass_loader = CassandraDataLoader(cass_model.session)
        cass_loader.load_telemetry_data(os.path.join(data_dir, 'vehicle_telemetry.csv'))
        cass_loader.load_trip_history(os.path.join(data_dir, 'trip_history.csv'))
        cass_loader.load_station_metrics(os.path.join(data_dir, 'station_hourly_metrics_with_day.csv'))
        cass_loader.load_vehicle_status(os.path.join(data_dir, 'vehicle_status.csv'))

        # 3. Consultas
        cass_queries = CassandraQueries(cass_model.session)
        cass_queries.execute_all_queries()

        cass_model.close()

    except Exception as e:
        print(f"CRITICAL ERROR CASSANDRA: {e}")
        print("Asegúrate de que el contenedor de Cassandra esté sano (healthy).")

    # ==========================================
    # MONGODB
    # ==========================================
    print("\n" + "-"*20 + " MONGODB " + "-"*20)
    try:
        # 1. Conexión y Modelo
        mongo_model = MongoDBCityRideModel('mongodb://admin:password@mongodb:27017/')
        mongo_model.create_collections_and_indexes()

        # 2. Carga de datos
        mongo_loader = MongoDBDataLoader(mongo_model.db)
        # Pasamos el directorio data/ para que cargue los .jsonl
        mongo_loader.load_all_data(data_dir)

        # 3. Consultas
        mongo_queries = MongoDBQueries(mongo_model.db)
        mongo_queries.execute_all_queries()

        mongo_model.close()

    except Exception as e:
        print(f"CRITICAL ERROR MONGODB: {e}")

if __name__ == "__main__":
    main()

