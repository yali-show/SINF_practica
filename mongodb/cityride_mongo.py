import json
import os
from datetime import datetime
from pymongo import MongoClient, ASCENDING, DESCENDING, GEOSPHERE

# ==========================================
# 1. MODEL & CONNECTION
# ==========================================
class MongoDBCityRideModel:
    def __init__(self, uri='mongodb://mongodb:27017/'):
        # Ajustamos el timeout para evitar bloqueos si no conecta rápido
        self.client = MongoClient(uri, serverSelectionTimeoutMS=5000)
        self.db = self.client['cityride_mongodb']

    def create_collections_and_indexes(self):
        """Crear colecciones e índices necesarios para las consultas"""
        print("  [MongoDB] Configurando índices...")

        # 1. Vehículos: Índices para estado y ubicación (geo)
        vehicles = self.db['vehicles']
        vehicles.create_index([('estacion_actual', ASCENDING), ('estado_general', ASCENDING)])
        vehicles.create_index([('ubicacion', GEOSPHERE)])

        # 2. Usuarios: Índices para plan y fecha (ordenamiento)
        users = self.db['users']
        users.create_index([('plan', ASCENDING), ('fecha_alta', DESCENDING)])

        # 3. Estaciones: Índice geoespacial y por barrio
        stations = self.db['stations']
        stations.create_index([('ubicacion', GEOSPHERE)])
        stations.create_index([('barrio', ASCENDING)])

        # 4. Tickets: Prioridad y estado
        tickets = self.db['maintenance_tickets']
        tickets.create_index([('estado', ASCENDING), ('prioridad', DESCENDING)])
        tickets.create_index([('vehiculo_id', ASCENDING)])

        # 5. Tarifas (solo colección)
        self.db['tarifas']

        print("  ✓ Colecciones e índices creados")

    def close(self):
        self.client.close()


# ==========================================
# 2. DATA LOADER
# ==========================================
class MongoDBDataLoader:
    def __init__(self, db):
        self.db = db

    def load_jsonl_file(self, file_path, collection_name):
        """Cargar datos desde archivo JSONL línea por línea"""
        if not os.path.exists(file_path):
            print(f"  ✗ Archivo no encontrado: {file_path}")
            return 0

        collection = self.db[collection_name]
        # Limpiar colección antes de cargar para evitar duplicados en pruebas
        collection.delete_many({})

        count = 0
        batch = []

        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                for line in f:
                    if line.strip():
                        data = json.loads(line.strip())

                        # Convertir fechas string a objetos datetime
                        if 'fecha_alta' in data:
                            data['fecha_alta'] = datetime.fromisoformat(data['fecha_alta'].replace('Z', '+00:00'))
                        if 'fecha_creacion' in data:
                            data['fecha_creacion'] = datetime.fromisoformat(data['fecha_creacion'].replace('Z', '+00:00'))

                        batch.append(data)
                        count += 1

                        # Insertar en lotes de 1000 para eficiencia
                        if len(batch) >= 1000:
                            collection.insert_many(batch)
                            batch = []

            # Insertar los restantes
            if batch:
                collection.insert_many(batch)

            print(f"  ✓ {collection_name}: {count} documentos")
            return count

        except Exception as e:
            print(f"  ✗ Error cargando {file_path}: {e}")
            return 0

    def load_all_data(self, data_dir):
        """Cargar todos los archivos requeridos"""
        print(f"  [Loader] Cargando datos JSONL desde {data_dir}...")

        files_map = [
            ('vehiculos.jsonl', 'vehicles'),
            ('usuarios.jsonl', 'users'),
            ('estaciones.jsonl', 'stations'),
            ('tickets_mantenimiento.jsonl', 'maintenance_tickets'),
            ('tarifas.jsonl', 'tarifas')
        ]

        total = 0
        for fname, collection in files_map:
            path = os.path.join(data_dir, fname)
            total += self.load_jsonl_file(path, collection)

        print(f"  ✓ Carga completa: {total} documentos totales")


# ==========================================
# 3. QUERIES
# ==========================================
class MongoDBQueries:
    def __init__(self, db):
        self.db = db

    def execute_all_queries(self):
        print("\n" + "="*60)
        print("EJECUTANDO CONSULTAS MONGODB")
        print("="*60)

        self.q1_nearby_stations()
        self.q2_non_operational()
        self.q3_premium_users()
        self.q4_stations_radius()
        self.q5_tickets()
        self.q6_pricing()

    def q1_nearby_stations(self):
        """1. Estaciones cercanas"""
        print("\n1. Estaciones cercanas (Prueba dinámica):")

        # TRUCO: Obtenemos una estación real de la BD para usar sus coordenadas
        reference_station = self.db['stations'].find_one()

        if reference_station and 'ubicacion' in reference_station:
            coords = reference_station['ubicacion']['coordinates']
            long, lat = coords[0], coords[1]
            print(f"   (Usando referencia: {reference_station.get('nombre')} en {lat}, {long})")
        else:
            # Fallback por defecto si falla
            long, lat = -3.703790, 40.416775

        query = {
            'ubicacion': {
                '$near': {
                    '$geometry': {'type': 'Point', 'coordinates': [long, lat]},
                    '$maxDistance': 2000  # Aumentamos a 2km por si acaso
                }
            }
        }
        stations = list(self.db['stations'].find(query, {'nombre': 1, 'barrio': 1}).limit(5))

        if not stations: print("   (Sin resultados cercanos)")
        for s in stations:
            print(f"   - {s.get('nombre')} ({s.get('barrio')})")

    def q2_non_operational(self):
        """2. Vehículos no operativos en estación"""
        station_id = "STA-006"
        print(f"\n2. Vehículos no operativos en {station_id}:")

        query = {
            'estacion_actual': station_id,
            'estado_general': {'$ne': 'operativo'}
        }
        vehicles = list(self.db['vehicles'].find(query, {'tipo': 1, 'estado_general': 1}))

        if not vehicles: print("   (Todos operativos o sin vehículos)")
        for v in vehicles:
            print(f"   - {v.get('_id')}: {v.get('tipo')} ({v.get('estado_general')})")

    def q3_premium_users(self):
        """3. Usuarios premium dados de alta este año"""
        print("\n3. Usuarios Premium (Alta este año):")
        curr_year = datetime.now().year
        start = datetime(curr_year, 1, 1)
        end = datetime(curr_year, 12, 31, 23, 59, 59)

        query = {
            'plan': 'premium',
            'fecha_alta': {'$gte': start, '$lte': end}
        }
        users = list(self.db['users'].find(query, {'nombre': 1, 'email': 1, 'fecha_alta': 1}).sort('fecha_alta', -1).limit(5))

        if not users:
            # Fallback si no hay datos de 2025 para mostrar algo
            print("   (Sin datos 2025, mostrando últimos premium generales)")
            users = list(self.db['users'].find({'plan': 'premium'}, {'nombre': 1, 'fecha_alta': 1}).sort('fecha_alta', -1).limit(3))

        for u in users:
            f_str = u['fecha_alta'].strftime('%Y-%m-%d') if isinstance(u.get('fecha_alta'), datetime) else str(u.get('fecha_alta'))
            print(f"   - {u.get('nombre')}: Alta {f_str}")

    def q4_stations_radius(self):
        """4. Conteo estaciones por barrio"""
        print("\n4. Estaciones por barrio (Radio dinámico):")

        # TRUCO: Usamos la misma lógica, cogemos una estación real
        reference_station = self.db['stations'].find_one()
        if reference_station:
            coords = reference_station['ubicacion']['coordinates']
            long, lat = coords[0], coords[1]
        else:
            long, lat = -3.703790, 40.416775

        pipeline = [
            {
                '$geoNear': {
                    'near': {'type': 'Point', 'coordinates': [long, lat]},
                    'distanceField': 'distance',
                    'maxDistance': 5000, # 5km para asegurar resultados
                    'spherical': True
                }
            },
            {
                '$group': {
                    '_id': '$barrio',
                    'count': {'$sum': 1}
                }
            },
            { '$sort': {'count': -1} }
        ]

        try:
            results = list(self.db['stations'].aggregate(pipeline))
            if not results: print("   (Sin resultados en el radio)")
            for r in results:
                print(f"   - {r['_id']}: {r['count']} estaciones")
        except Exception as e:
            print(f"   Error en agregación: {e}")

    def q5_tickets(self):
        """5. Tickets alta prioridad abiertos"""
        print("\n5. Tickets abiertos (Alta prioridad):")
        query = {'estado': 'abierto', 'prioridad': 'alta'}
        tickets = list(self.db['maintenance_tickets'].find(query).limit(3))

        for t in tickets:
            last_note = t['anotaciones'][-1] if t.get('anotaciones') else "Sin notas"
            print(f"   - {t.get('_id')} ({t.get('motivo')}): {last_note}")

    def q6_pricing(self):
        """6. Cálculo precio efectivo"""
        print("\n6. Precio efectivo por minuto (Tarifa Base):")
        tariff = self.db['tarifas'].find_one({'tipo': 'base'})

        if tariff:
            price_min = tariff.get('precio_por_minuto', 0.15)
            unlock = tariff.get('cargos_adicionales', {}).get('desbloqueo', 1.0)

            # Cálculo distribuido en 10 min
            effective = price_min + (unlock / 10)

            print(f"   - Precio base: {price_min}€/min")
            print(f"   - Desbloqueo: {unlock}€")
            print(f"   - Precio efectivo (viaje 10 min): {effective:.3f}€/min")
        else:
            print("   (Tarifa base no encontrada)")

