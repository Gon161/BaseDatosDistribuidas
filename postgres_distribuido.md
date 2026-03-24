# PostgreSQL y Bases de Datos Distribuidas

## Índice

1. [¿Qué es una base de datos distribuida?](#1-qué-es-una-base-de-datos-distribuida)
2. [El teorema CAP](#2-el-teorema-cap)
3. [Cómo PostgreSQL aborda la distribución](#3-cómo-postgresql-aborda-la-distribución)
4. [Creación de tablas en PostgreSQL](#4-creación-de-tablas-en-postgresql)
5. [Fragmentación (Sharding)](#5-fragmentación-sharding)
6. [Base de datos distribuida completa con Citus](#6-base-de-datos-distribuida-completa-con-citus)
7. [Consultas distribuidas](#7-consultas-distribuidas)
8. [Comandos esenciales de administración](#8-comandos-esenciales-de-administración)
9. [Conceptos clave](#9-conceptos-clave)
10. [Referencia rápida de tipos de datos](#10-referencia-rápida-de-tipos-de-datos)

---

## 1. ¿Qué es una base de datos distribuida?

Una base de datos distribuida almacena datos en múltiples nodos físicos o lógicos conectados por red, colaborando para dar la ilusión de un único sistema coherente.

### Centralizada vs. Distribuida

| Característica | Centralizada | Distribuida |
|---|---|---|
| Nodos | 1 | 2 o más |
| Escalabilidad | Vertical (más RAM/CPU) | Horizontal (más nodos) |
| Punto de fallo | Único (SPOF) | Tolerante a fallos |
| Consistencia | Siempre fuerte | Configurable |
| Complejidad | Baja | Alta |

### Ventajas de la distribución

- **Alta disponibilidad**: si un nodo cae, el sistema sigue operando.
- **Escalabilidad horizontal**: agregar nodos en lugar de hardware más caro.
- **Distribución geográfica**: datos más cerca del usuario final.
- **Mayor throughput**: lectura/escritura paralela entre nodos.

---

## 2. El teorema CAP

Todo sistema distribuido solo puede garantizar **2 de estas 3 propiedades** simultáneamente:

```
         Consistencia (C)
              /\
             /  \
            /    \
           / CA   \
          /--------\
    CP   /    ??    \   AP
        /            \
       /              \
Disponibilidad (A) --- Tolerancia a particiones (P)
```

| Combinación | Descripción | Ejemplo |
|---|---|---|
| **CP** | Consistencia + Tolerancia a particiones | PostgreSQL distribuido (Citus, Patroni) |
| **AP** | Disponibilidad + Tolerancia a particiones | Cassandra, CouchDB |
| **CA** | Consistencia + Disponibilidad | Solo posible sin distribución (nodo único) |

> PostgreSQL nativo prioriza **consistencia fuerte**. Al distribuirse con Citus o Patroni, opera en modo **CP**.

---

## 3. Cómo PostgreSQL aborda la distribución

PostgreSQL no es nativamente distribuido, pero su ecosistema ofrece tres estrategias:

### 3.1 Replicación Streaming

Un nodo primario recibe escrituras y las propaga a réplicas de solo lectura.

```
Primario (R+W)
    ├── Réplica 1 (R)
    └── Réplica 2 (R)
```

- Nativo en PostgreSQL sin extensiones.
- Las réplicas sirven consultas de lectura (read scaling).
- Failover automático con herramientas como **Patroni**.

### 3.2 Sharding con Citus

Los datos se dividen horizontalmente entre múltiples nodos (workers). Un nodo coordinador enruta las consultas.

```
Aplicación → Coordinador → Worker 1 (shards 0,2,4)
                        → Worker 2 (shards 1,3,5)
```

- Escala escrituras y lecturas horizontalmente.
- Consultas paralelas entre workers.
- Requiere la extensión **Citus**.

### 3.3 Federación con FDW

PostgreSQL puede consultar datos en servidores remotos mediante **Foreign Data Wrappers**, componiendo resultados de múltiples fuentes.

```sql
-- Acceso transparente a una tabla remota
SELECT * FROM servidor_remoto.ventas;
```

---

## 4. Creación de tablas en PostgreSQL

### Sintaxis general

```sql
CREATE TABLE nombre_tabla (
    columna1  tipo_dato    restricciones,
    columna2  tipo_dato    restricciones,
    ...
);
```

### Tabla básica

```sql
CREATE TABLE clientes (
    id          SERIAL PRIMARY KEY,
    nombre      VARCHAR(100) NOT NULL,
    email       VARCHAR(150) UNIQUE NOT NULL,
    fecha_alta  DATE DEFAULT CURRENT_DATE
);
```

### Tabla con llave foránea

```sql
CREATE TABLE pedidos (
    id           SERIAL PRIMARY KEY,
    cliente_id   INT NOT NULL REFERENCES clientes(id),
    total        NUMERIC(10, 2) NOT NULL CHECK (total > 0),
    estado       VARCHAR(20) DEFAULT 'pendiente'
                   CHECK (estado IN ('pendiente', 'enviado', 'entregado')),
    creado_en    TIMESTAMP DEFAULT NOW()
);
```

### Tabla con tipos avanzados de PostgreSQL

```sql
CREATE TABLE productos (
    id           SERIAL PRIMARY KEY,
    nombre       VARCHAR(200) NOT NULL,
    precio       NUMERIC(10,2) NOT NULL,
    tags         TEXT[],        -- arreglo
    atributos    JSONB,         -- JSON binario indexable
    activo       BOOLEAN DEFAULT TRUE,
    stock        INT DEFAULT 0 CHECK (stock >= 0)
);
```

```sql
-- Insertar con JSONB y arreglos
INSERT INTO productos (nombre, precio, tags, atributos)
VALUES (
    'Teclado mecánico',
    899.99,
    ARRAY['electronica', 'oficina'],
    '{"color": "negro", "switches": "red", "retroiluminado": true}'
);

-- Consultar dentro del JSON y el arreglo
SELECT nombre, atributos->>'color' AS color, tags[1] AS primera_etiqueta
FROM productos;
```

### Restricciones más comunes

```sql
CREATE TABLE ejemplo (
    id       SERIAL PRIMARY KEY,          -- llave primaria
    codigo   VARCHAR(10) UNIQUE,          -- valor único
    nombre   TEXT NOT NULL,               -- obligatorio
    edad     INT CHECK (edad >= 0),       -- validación
    pais     VARCHAR(50) DEFAULT 'México' -- valor por defecto
);
```

---

## 5. Fragmentación (Sharding)

### 5.1 Particionamiento por rango (RANGE)

Divide los datos según rangos de valores de la clave de fragmentación.

```sql
-- Tabla padre particionada por rango
CREATE TABLE pedidos (
    id          BIGSERIAL,
    cliente_id  INT NOT NULL,
    total       NUMERIC(10,2),
    creado_en   TIMESTAMP DEFAULT NOW()
) PARTITION BY RANGE (cliente_id);

-- Fragmento 1: clientes del 1 al 333
CREATE TABLE pedidos_shard_1
    PARTITION OF pedidos
    FOR VALUES FROM (1) TO (334);

-- Fragmento 2: clientes del 334 al 666
CREATE TABLE pedidos_shard_2
    PARTITION OF pedidos
    FOR VALUES FROM (334) TO (667);

-- Fragmento 3: clientes del 667 al 999
CREATE TABLE pedidos_shard_3
    PARTITION OF pedidos
    FOR VALUES FROM (667) TO (1000);
```

PostgreSQL enruta automáticamente al fragmento correcto:

```sql
INSERT INTO pedidos (cliente_id, total) VALUES (50,  100.00);  -- → shard_1
INSERT INTO pedidos (cliente_id, total) VALUES (400, 250.00);  -- → shard_2
INSERT INTO pedidos (cliente_id, total) VALUES (800, 75.50);   -- → shard_3

-- Consulta transparente
SELECT * FROM pedidos WHERE cliente_id = 400;

-- Ver en qué shard físico están los datos
SELECT tableoid::regclass AS shard, * FROM pedidos;
```

### 5.2 Particionamiento por hash (HASH)

Distribuye los datos de forma uniforme mediante una función hash sobre la clave.

```sql
CREATE TABLE usuarios (
    id      BIGSERIAL,
    nombre  TEXT NOT NULL,
    email   TEXT NOT NULL,
    pais    TEXT
) PARTITION BY HASH (id);

-- 4 fragmentos
CREATE TABLE usuarios_shard_0 PARTITION OF usuarios
    FOR VALUES WITH (MODULUS 4, REMAINDER 0);

CREATE TABLE usuarios_shard_1 PARTITION OF usuarios
    FOR VALUES WITH (MODULUS 4, REMAINDER 1);

CREATE TABLE usuarios_shard_2 PARTITION OF usuarios
    FOR VALUES WITH (MODULUS 4, REMAINDER 2);

CREATE TABLE usuarios_shard_3 PARTITION OF usuarios
    FOR VALUES WITH (MODULUS 4, REMAINDER 3);
```

```sql
-- Generar datos de prueba
INSERT INTO usuarios (nombre, email, pais)
SELECT
    'Usuario ' || g,
    'user' || g || '@test.com',
    (ARRAY['México','Colombia','Argentina','España'])[1 + (g % 4)]
FROM generate_series(1, 1000) g;

-- Verificar distribución entre shards
SELECT tableoid::regclass AS shard, COUNT(*) AS registros
FROM usuarios
GROUP BY tableoid
ORDER BY shard;
```

### 5.3 Verificar particionamiento

```sql
SELECT
    parent.relname  AS tabla_padre,
    child.relname   AS fragmento,
    pg_get_expr(c.relpartbound, c.oid) AS rango
FROM pg_inherits i
JOIN pg_class parent ON i.inhparent = parent.oid
JOIN pg_class child  ON i.inhrelid  = child.oid
JOIN pg_class c      ON c.oid       = child.oid
WHERE parent.relname = 'pedidos';
```

### 5.4 Índices en tablas fragmentadas

```sql
-- El índice se aplica a todos los shards automáticamente
CREATE INDEX idx_usuarios_pais  ON usuarios (pais);
CREATE INDEX idx_usuarios_email ON usuarios (email);

-- Verificar uso del índice
EXPLAIN ANALYZE
SELECT * FROM usuarios WHERE email = 'user42@test.com';
```

---

## 6. Base de datos distribuida completa con Citus

### 6.1 Docker Compose (3 nodos)

```yaml
version: '3.8'

services:

  coordinator:
    image: citusdata/citus:12.1
    container_name: citus_coordinator
    ports:
      - "5432:5432"
    environment:
      POSTGRES_USER: admin
      POSTGRES_PASSWORD: secret
      POSTGRES_DB: tienda
    volumes:
      - ./coordinator/init.sql:/docker-entrypoint-initdb.d/init.sql
      - coordinator_data:/var/lib/postgresql/data
    networks:
      - pg_net

  worker1:
    image: citusdata/citus:12.1
    container_name: citus_worker1
    ports:
      - "5433:5432"
    environment:
      POSTGRES_USER: admin
      POSTGRES_PASSWORD: secret
      POSTGRES_DB: tienda
    volumes:
      - ./workers/init.sql:/docker-entrypoint-initdb.d/init.sql
      - worker1_data:/var/lib/postgresql/data
    networks:
      - pg_net

  worker2:
    image: citusdata/citus:12.1
    container_name: citus_worker2
    ports:
      - "5434:5432"
    environment:
      POSTGRES_USER: admin
      POSTGRES_PASSWORD: secret
      POSTGRES_DB: tienda
    volumes:
      - ./workers/init.sql:/docker-entrypoint-initdb.d/init.sql
      - worker2_data:/var/lib/postgresql/data
    networks:
      - pg_net

volumes:
  coordinator_data:
  worker1_data:
  worker2_data:

networks:
  pg_net:
    driver: bridge
```

**`coordinator/init.sql`**

```sql
CREATE EXTENSION IF NOT EXISTS citus;
```

**`workers/init.sql`**

```sql
CREATE EXTENSION IF NOT EXISTS citus;
```

### 6.2 Iniciar y registrar workers

```bash
docker compose up -d

# Conectar al coordinador
docker compose exec coordinator psql -U admin -d tienda
```

```sql
-- Registrar workers
SELECT citus_add_node('worker1', 5432);
SELECT citus_add_node('worker2', 5432);

-- Verificar nodos activos
SELECT node_id, node_name, port, isactive
FROM pg_dist_node;
```

### 6.3 Esquema distribuido

Citus trabaja con tres tipos de tablas:

```sql
-- ① TABLA DE REFERENCIA: replicada completa en todos los nodos
--    Ideal para catálogos pequeños
CREATE TABLE categorias (
    id     SERIAL PRIMARY KEY,
    nombre TEXT NOT NULL,
    activa BOOLEAN DEFAULT TRUE
);
SELECT create_reference_table('categorias');

-- ② TABLA DISTRIBUIDA: fragmentada por shard_key entre workers
CREATE TABLE clientes (
    id        BIGSERIAL PRIMARY KEY,
    nombre    TEXT NOT NULL,
    email     TEXT UNIQUE NOT NULL,
    pais      TEXT,
    creado_en TIMESTAMP DEFAULT NOW()
);
SELECT create_distributed_table('clientes', 'id');

-- Co-ubicar pedidos con clientes (mismo shard_key = JOINs locales eficientes)
CREATE TABLE pedidos (
    id           BIGSERIAL,
    cliente_id   BIGINT NOT NULL,
    categoria_id INT REFERENCES categorias(id),
    total        NUMERIC(12,2) CHECK (total > 0),
    estado       TEXT DEFAULT 'pendiente',
    fecha        TIMESTAMP DEFAULT NOW()
);
SELECT create_distributed_table('pedidos', 'cliente_id');
```

> La **co-ubicación** garantiza que los pedidos de un cliente vivan en el mismo worker que ese cliente, haciendo los JOINs locales y evitando transferencia de datos entre nodos.

### 6.4 Insertar datos masivos

```sql
-- Tabla de referencia (va a todos los workers)
INSERT INTO categorias (nombre) VALUES
    ('Electrónica'), ('Ropa'), ('Hogar'), ('Deportes'), ('Libros');

-- 100,000 clientes distribuidos automáticamente
INSERT INTO clientes (nombre, email, pais)
SELECT
    'Cliente ' || g,
    'cliente' || g || '@mail.com',
    (ARRAY['México','Colombia','Argentina','España','Chile'])[1 + (g % 5)]
FROM generate_series(1, 100000) g;

-- 500,000 pedidos
INSERT INTO pedidos (cliente_id, categoria_id, total, estado)
SELECT
    (random() * 99999 + 1)::bigint,
    (random() * 4 + 1)::int,
    (random() * 5000 + 10)::numeric(12,2),
    (ARRAY['pendiente','enviado','entregado','cancelado'])[1 + (random()*3)::int]
FROM generate_series(1, 500000);
```

### 6.5 Simular falla de un worker

```bash
# Detener worker1
docker compose stop worker1
```

```sql
-- Verificar salud del clúster desde el coordinador
SELECT * FROM citus_check_cluster_node_health();

-- Restaurar el worker
-- (en otra terminal)
docker compose start worker1

-- Confirmar que volvió
SELECT * FROM citus_get_active_worker_nodes();
```

### 6.6 Agregar un tercer worker en caliente

```bash
docker compose up -d worker3
```

```sql
-- Registrar el nuevo nodo
SELECT citus_add_node('worker3', 5432);

-- Rebalancear shards al nuevo nodo
SELECT citus_rebalance_start();

-- Monitorear el progreso
SELECT * FROM citus_rebalance_status();
```

---

## 7. Consultas distribuidas

### JOIN distribuido entre tablas co-ubicadas

```sql
-- Citus ejecuta esto en paralelo en todos los workers y agrega el resultado
SELECT
    c.pais,
    COUNT(DISTINCT c.id)        AS clientes,
    COUNT(p.id)                 AS pedidos,
    SUM(p.total)::NUMERIC(15,2) AS facturacion
FROM clientes c
JOIN pedidos p ON p.cliente_id = c.id
WHERE p.estado = 'entregado'
GROUP BY c.pais
ORDER BY facturacion DESC;
```

### Ver el plan de ejecución distribuido

```sql
-- Buscar "Custom Scan (Citus Adaptive)" para confirmar ejecución distribuida
EXPLAIN (VERBOSE, ANALYZE)
SELECT pais, COUNT(*) FROM clientes GROUP BY pais;
```

### Ver distribución de shards entre workers

```sql
-- En qué worker vive cada shard
SELECT
    logicalrelid AS tabla,
    shardid,
    nodename     AS worker,
    nodeport
FROM pg_dist_shard_placement
JOIN pg_dist_shard USING (shardid)
WHERE logicalrelid = 'pedidos'::regclass
ORDER BY shardid
LIMIT 10;
```

```sql
-- Contar registros por shard (verificar balance)
SELECT
    shardid,
    result AS conteo
FROM run_command_on_shards(
    'pedidos',
    'SELECT COUNT(*) FROM %s'
);
```

---

## 8. Comandos esenciales de administración

### Gestión de nodos

| Comando | Descripción |
|---|---|
| `SELECT * FROM pg_dist_node;` | Ver todos los nodos registrados |
| `SELECT citus_add_node('host', port);` | Agregar un worker |
| `SELECT citus_remove_node('host', port);` | Eliminar un worker |
| `SELECT * FROM citus_get_active_worker_nodes();` | Ver workers activos |
| `SELECT * FROM citus_check_cluster_node_health();` | Salud del clúster |

### Gestión de shards

| Comando | Descripción |
|---|---|
| `SELECT * FROM pg_dist_shard;` | Ver todos los shards |
| `SELECT * FROM pg_dist_shard_placement;` | Ver ubicación de shards |
| `SELECT citus_rebalance_start();` | Rebalancear shards |
| `SELECT * FROM citus_rebalance_status();` | Estado del rebalanceo |

### Tablas distribuidas

| Comando | Descripción |
|---|---|
| `SELECT create_distributed_table('t', 'col');` | Distribuir tabla por columna |
| `SELECT create_reference_table('t');` | Tabla de referencia (replicada) |
| `SELECT undistribute_table('t');` | Convertir de vuelta a local |

---

## 9. Conceptos clave

### Consistencia eventual vs. fuerte

En sistemas distribuidos la consistencia fuerte tiene un costo en latencia. PostgreSQL sincrónico garantiza consistencia fuerte; la replicación asíncrona permite consistencia eventual.

### Latencia de red

A diferencia de un solo nodo donde el disco es el cuello de botella, en sistemas distribuidos la red introduce latencia variable que puede dominar el tiempo de respuesta.

### Quórum

En alta disponibilidad, un nodo solo puede asumir el rol de primario si una mayoría de nodos lo confirma, evitando el fenómeno de **split-brain**.

### Transacciones distribuidas (2PC)

Cuando una transacción abarca múltiples nodos se necesita el protocolo de **commit en dos fases**:

1. **Fase prepare**: el coordinador pregunta a todos los nodos si pueden confirmar.
2. **Fase commit**: si todos responden OK, el coordinador ordena confirmar. Si alguno falla, ordena rollback.

PostgreSQL implementa 2PC de forma nativa. Citus lo usa automáticamente para operaciones distribuidas.

### Shard key

La columna usada para determinar en qué nodo vive un registro. Una buena shard key:
- Tiene alta cardinalidad (muchos valores distintos).
- Distribuye los datos de forma uniforme.
- Aparece frecuentemente en las cláusulas WHERE y JOIN.

### Co-ubicación

Cuando dos tablas usan la misma shard key, Citus garantiza que las filas relacionadas vivan en el mismo worker, permitiendo JOINs locales sin transferencia de datos entre nodos.

---

## 10. Referencia rápida de tipos de datos

| Tipo | Uso |
|---|---|
| `SERIAL` / `BIGSERIAL` | Entero autoincremental |
| `INT` / `BIGINT` | Enteros |
| `NUMERIC(p,s)` | Decimal exacto (dinero) |
| `FLOAT8` | Punto flotante |
| `VARCHAR(n)` | Texto con límite |
| `TEXT` | Texto sin límite |
| `BOOLEAN` | true / false |
| `DATE` | Solo fecha |
| `TIMESTAMP` | Fecha y hora |
| `TIMESTAMPTZ` | Fecha y hora con zona horaria |
| `UUID` | Identificador único global |
| `JSONB` | JSON binario indexable |
| `TEXT[]` | Arreglo de texto |
| `INT[]` | Arreglo de enteros |

### Tipos UUID

```sql
-- Generar UUID automático (requiere extensión)
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE eventos (
    id         UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
    nombre     TEXT NOT NULL,
    ocurrido_en TIMESTAMPTZ DEFAULT NOW()
);
```

---

## Comparativa de estrategias

| | Nodo único | Particionamiento nativo | Citus |
|---|---|---|---|
| Nodos | 1 | 1 | 2 o más |
| Escalabilidad | Vertical | Vertical | Horizontal real |
| Configuración | Solo SQL | Solo SQL | Docker + extensión |
| Consultas paralelas | No | Limitadas | Completas |
| Tolerancia a fallos | No | No | Sí (con réplicas) |
| Caso de uso | Proyectos pequeños | Tablas muy grandes | Millones de usuarios |

---

*PostgreSQL versión 16+ · Citus versión 12.1+*
