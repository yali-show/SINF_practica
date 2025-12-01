import csv
from datetime import datetime, date
from cassandra.cluster import Cluster
from cassandra.policies import DCAwareRoundRobinPolicy
from cassandra.query import BatchStatement, SimpleStatement

# ==========================================
# 1. MODEL & CONNECTION
# ==========================================
class CassandraCityRideModel:
    def __init__(self, hosts=['127.0.0.1']):
        self.hosts = hosts
        self.cluster = None
        self.session = None

    def connect(self):
        """Conectar al cluster"""
        if not self.session:
            print(f"  [Cassandra] Conectando a {self.hosts}...")
            try:
                self.cluster = Cluster(
                    self.hosts,
                    port=9042,
                    load_balancing_policy=DCAwareRoundRobinPolicy(local_dc='datacenter1')
                )
                self.session = self.cluster.connect()
                print("  ✓ Conexión establecida")
            except Exception as e:
                print(f"  ✗ Error conectando a Cassandra: {e}")
                raise

    def create_keyspace(self):
        self.connect()
        print("  [Cassandra] Creando Keyspace...")
        query = """
            CREATE KEYSPACE IF NOT EXISTS cityride
            WITH replication = {
                'class': 'SimpleStrategy',
                'replication_factor': 1
            }
            AND durable_writes = true;
        """
        self.session.execute(query)
        self.session.set_keyspace('cityride')

    def create_tables(self):
        """Crear tablas optimizadas"""
        self.connect()
        self.session.set_keyspace('cityride')
        print("  [Cassandra] Creando Tablas...")

        queries = [
            # 1. Telemetría (Query 1)
            """CREATE TABLE IF NOT EXISTS telemetry_last_20 (
                vehicle_id text,
                date date,
                timestamp timestamp,
                latitude decimal,
                longitude decimal,
                battery_level decimal,
                speed decimal,
                PRIMARY KEY ((vehicle_id, date), timestamp)
            ) WITH CLUSTERING ORDER BY (timestamp DESC);""",

            # 2. GPS por rango (Query 2)
            """CREATE TABLE IF NOT EXISTS gps_by_time_range (
                vehicle_id text,
                date date,
                hour int,
                timestamp timestamp,
                latitude decimal,
                longitude decimal,
                PRIMARY KEY ((vehicle_id, date, hour), timestamp)
            ) WITH CLUSTERING ORDER BY (timestamp DESC);""",

            # 3. Historial viajes (Query 3)
            """CREATE TABLE IF NOT EXISTS vehicle_trip_history (
                vehicle_id text,
                start_date date,
                start_time timestamp,
                end_time timestamp,
                duration_min int,
                origin_station text,
                destination_station text,
                user_id text,
                cost_eur decimal,
                PRIMARY KEY (vehicle_id, start_date, start_time)
            ) WITH CLUSTERING ORDER BY (start_date DESC, start_time DESC);""",

            # 4. Métricas por estación (Query 4 & 5)
            """CREATE TABLE IF NOT EXISTS station_hourly_trips (
                station_id text,
                date date,
                hour int,
                trip_count int,
                total_duration int,
                PRIMARY KEY ((station_id, date), hour)
            );""",

            # 6. Estado actual (Query 6)
            """CREATE TABLE IF NOT EXISTS vehicle_current_status (
                vehicle_id text PRIMARY KEY,
                latitude decimal,
                longitude decimal,
                battery_level decimal,
                current_station text,
                service_status text,
                last_update timestamp
            );"""
        ]

        for q in queries:
            self.session.execute(q)
        print("  ✓ Tablas listas")

    def close(self):
        if self.cluster:
            self.cluster.shutdown()

# ==========================================
# 2. DATA LOADER
# ==========================================
class CassandraDataLoader:
    def __init__(self, session):
        self.session = session
        self.session.set_keyspace('cityride')

    def load_telemetry_data(self, file_path):
        print(f"  [Loader] Cargando telemetría desde {file_path}...")
        telemetry_stmt = self.session.prepare("""
            INSERT INTO telemetry_last_20 (vehicle_id, date, timestamp, latitude, longitude, battery_level, speed)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """)
        gps_stmt = self.session.prepare("""
            INSERT INTO gps_by_time_range (vehicle_id, date, hour, timestamp, latitude, longitude)
            VALUES (?, ?, ?, ?, ?, ?)
        """)

        batch = BatchStatement()
        count = 0
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    try:
                        fecha = datetime.strptime(row['fecha'], '%Y-%m-%d').date()
                        ts = datetime.strptime(row['timestamp'], '%Y-%m-%d %H:%M:%S.%f')

                        batch.add(telemetry_stmt, (
                            row['vehiculo_id'], fecha, ts,
                            float(row['latitud']), float(row['longitud']),
                            float(row['nivel_bateria']), float(row['velocidad'])
                        ))

                        self.session.execute(gps_stmt, (
                            row['vehiculo_id'], fecha, ts.hour, ts,
                            float(row['latitud']), float(row['longitud'])
                        ))

                        count += 1
                        if count % 100 == 0:
                            self.session.execute(batch)
                            batch = BatchStatement()
                    except ValueError: continue
            if len(batch) > 0: self.session.execute(batch)
            print(f"  ✓ {count} registros de telemetría cargados")
        except FileNotFoundError:
            print(f"  ✗ Archivo no encontrado: {file_path}")

    def load_trip_history(self, file_path):
        print(f"  [Loader] Cargando viajes desde {file_path}...")
        stmt = self.session.prepare("""
            INSERT INTO vehicle_trip_history (vehicle_id, start_date, start_time, end_time, duration_min, origin_station, destination_station, user_id, cost_eur)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """)
        batch = BatchStatement()
        count = 0
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    try:
                        start = datetime.strptime(row['inicio_viaje'], '%Y-%m-%d %H:%M:%S.%f')
                        end = datetime.strptime(row['fin_viaje'], '%Y-%m-%d %H:%M:%S.%f')
                        batch.add(stmt, (
                            row['vehiculo_id'], start.date(), start, end,
                            int(row['duracion_min']), row['estacion_origen'],
                            row['estacion_destino'], row['usuario_id'], float(row['coste_eur'])
                        ))
                        count += 1
                        if count % 50 == 0:
                            self.session.execute(batch)
                            batch = BatchStatement()
                    except ValueError: continue
            if len(batch) > 0: self.session.execute(batch)
            print(f"  ✓ {count} viajes cargados")
        except FileNotFoundError:
            print(f"  ✗ Archivo no encontrado: {file_path}")

    def load_station_metrics(self, file_path):
        print("  [Loader] Cargando métricas...")
        stmt = self.session.prepare("""
            INSERT INTO station_hourly_trips (station_id, date, hour, trip_count, total_duration)
            VALUES (?, ?, ?, ?, ?)
        """)
        count = 0
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    try:
                        d = datetime.strptime(row['day'], '%Y-%m-%d').date()
                        h = int(datetime.strptime(row['fecha_hora'], '%Y-%m-%d %H:%M:%S').hour)
                        self.session.execute(stmt, (
                            row['estacion_id'], d, h, int(row['num_viajes']), int(row['duracion_total_min'])
                        ))
                        count += 1
                    except ValueError: continue
            print(f"  ✓ {count} métricas cargadas")
        except FileNotFoundError:
             print(f"  ✗ Archivo no encontrado: {file_path}")

    def load_vehicle_status(self, file_path):
        print("  [Loader] Cargando estado vehículos...")
        stmt = self.session.prepare("""
            INSERT INTO vehicle_current_status (vehicle_id, latitude, longitude, battery_level, current_station, service_status, last_update)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """)
        count = 0
        now = datetime.now()
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    try:
                        lat = float(row['latitud']) if row['latitud'] else None
                        lon = float(row['longitud']) if row['longitud'] else None
                        bat = float(row['nivel_bateria']) if row['nivel_bateria'] else None
                        self.session.execute(stmt, (
                            row['vehiculo_id'], lat, lon, bat,
                            row['estacion_actual'] or None, row['estado_servicio'], now
                        ))
                        count += 1
                    except ValueError: continue
            print(f"  ✓ {count} estados cargados")
        except FileNotFoundError:
             print(f"  ✗ Archivo no encontrado: {file_path}")

# ==========================================
# 3. QUERIES
# ==========================================
class CassandraQueries:
    def __init__(self, session):
        self.session = session
        self.session.set_keyspace('cityride')

    def execute_all_queries(self):
        print("\n" + "="*60)
        print("EJECUTANDO CONSULTAS CASSANDRA")
        print("="*60)
        self.q1(); self.q2(); self.q3(); self.q4(); self.q5(); self.q6()

    def q1(self):
        print("\n1. Últimos 20 registros telemetría (VEH-00001, Hoy):")
        # Consulta principal (Correcta, usa vehicle_id y date)
        rows = list(self.session.execute(
            "SELECT timestamp, latitude, longitude, battery_level FROM telemetry_last_20 WHERE vehicle_id = %s AND date = %s LIMIT 20",
            ('VEH-00001', date.today())
        ))

        if not rows:
             print("   (Sin datos de hoy, probando consulta general...)")
             # --- CAMBIO AQUÍ: Añadimos ALLOW FILTERING al final ---
             rows = list(self.session.execute(
                 "SELECT timestamp, battery_level FROM telemetry_last_20 WHERE vehicle_id = 'VEH-00001' LIMIT 5 ALLOW FILTERING"
             ))
             # ------------------------------------------------------

        for r in rows: print(f"   - {r.timestamp}: Bat {r.battery_level}%")

    def q2(self):
        print("\n2. Posición GPS (VEH-00260, rango 10 min):")
        # Ejemplo fijo para la práctica
        start = datetime(2025, 9, 21, 23, 40)
        end = datetime(2025, 9, 21, 23, 50)
        query = "SELECT timestamp, latitude, longitude FROM gps_by_time_range WHERE vehicle_id=%s AND date=%s AND hour IN %s AND timestamp >= %s AND timestamp <= %s"
        rows = self.session.execute(query, ('VEH-00260', start.date(), [23], start, end))
        for r in rows: print(f"   - {r.timestamp}: ({r.latitude}, {r.longitude})")

    def q3(self):
        print("\n3. Historial viajes (VEH-00146):")
        rows = self.session.execute("SELECT start_time, duration_min, cost_eur FROM vehicle_trip_history WHERE vehicle_id = %s LIMIT 5", ('VEH-00146',))
        for r in rows: print(f"   - {r.start_time}: {r.duration_min} min, {r.cost_eur}€")

    def q4(self):
        print("\n4. Viajes por hora (STA-001, 2025-09-10):")
        rows = self.session.execute("SELECT hour, trip_count FROM station_hourly_trips WHERE station_id = %s AND date = %s", ('STA-001', date(2025, 9, 10)))
        for r in rows: print(f"   - {r.hour}h: {r.trip_count} viajes")

    def q5(self):
        print("\n5. Duración media (STA-001):")
        rows = list(self.session.execute("SELECT trip_count, total_duration FROM station_hourly_trips WHERE station_id = %s AND date = %s", ('STA-001', date(2025, 9, 10))))
        total_trips = sum(r.trip_count for r in rows)
        total_dur = sum(r.total_duration for r in rows)
        if total_trips: print(f"   - Media: {total_dur/total_trips:.2f} min")

    def q6(self):
        print("\n6. Estado actual (VEH-00001):")
        row = self.session.execute("SELECT * FROM vehicle_current_status WHERE vehicle_id = %s", ('VEH-00001',)).one()
        if row: print(f"   - {row.service_status}, Bat: {row.battery_level}%")

