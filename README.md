# LSDFS Cloud — Servicios Paralelos de Indexación (`INDEX`) y Compactación (`PACK`) en Java Puro

Proyecto para el curso de **Programación Concurrente y Paralela**. Implementa en **100% Java puro (sin frameworks)** un motor de gestión de archivos binarios de registros de longitud variable (**LSDFS**) desplegable en la nube, con una aplicación web sencilla para consultar/actualizar datos reales, inspeccionar la metadata y ejecutar benchmarks de los servicios paralelos `INDEX()` y `PACK()`.

---

## Características principales

* **Cero frameworks:** utiliza únicamente el JDK estándar (`com.sun.net.httpserver.HttpServer`, `java.nio.channels.FileChannel`, `java.util.concurrent.*`).
* **Almacenamiento 100% binario (sin JSON en el compactado):**
  * `storage/data/registros.bin`: registros autodescriptivos `[Flag_Activo (1B) | Longitud_Payload (4B) | Campos...]`.
  * `storage/metadata/registros.meta`: metadata binaria atómica (esquema, activos vs. eliminados, fragmentación, tamaños y estado de índices).
  * `storage/indexes/idx_<campo>.bin`: índices binarios ordenados `(Valor_Campo, Offset)` con búsqueda binaria $O(\log N)$ directa en disco.
* **Datos reales (no generados):** `RealDatasetLoader` importa cualquier archivo `.csv` real ubicado en `dataset/` e infiere automáticamente los tipos (`INT`, `LONG`, `DOUBLE`, `STRING`).
* **Comparación de estrategias concurrentes y paralelas:**
  * **`INDEX()`:**
    1. `SEQUENTIAL`: línea base ($1$ hilo) para medir $T_1$.
    2. `THREAD_PER_INDEX`: 1 hilo dedicado por cada campo/índice (paralelismo de tareas).
    3. `PARALLEL_DATA_FORKJOIN`: división en bloques alineados con `ForkJoinPool` + *K-Way Merge* (`PriorityQueue`).
    4. `SYNCHRONIZED_QUEUE`: cola sincronizada (`LinkedBlockingQueue`, Productor–Consumidor) midiendo el *Response Time* de encolado frente al tiempo total.
  * **`PACK()`:**
    1. `SEQUENTIAL`: compactación binaria secuencial ($T_1$).
    2. `PARALLEL_STREAM_COMPACTION`: escaneo paralelo por bloques $\rightarrow$ *Exclusive Prefix Sum* $\rightarrow$ escritura posicional sin *locks* mediante `FileChannel.write(buffer, offset)`.

---

## Cómo usar con un dataset real

1. Descarga un dataset real en formato `.csv` (por ejemplo: transacciones financieras de Kaggle, *NYC Taxi Trips*, *Airline On-Time Performance* o datos abiertos públicos).
2. Colócalo dentro de la carpeta `dataset/` (por ejemplo `dataset/transacciones_reales.csv`).
3. Al iniciar el servidor, se importará automáticamente a formato binario (o podrás seleccionarlo desde la barra superior de la web y pulsar **Cargar CSV Real**).

---

## Compilación y ejecución local

### Windows (PowerShell)
```powershell
.\scripts\build.ps1
.\scripts\run.ps1 -Port 8080
```

### Linux / macOS
```bash
chmod +x scripts/build.sh scripts/run.sh
./scripts/build.sh
./scripts/run.sh 8080
```

Abre en el navegador: **http://localhost:8080**

---

## Despliegue en la Nube (VM Multi-vCPU / Docker)

> **Recomendación HPC:** para observar *Speedup* real ($S_p > 1$) con 2, 4 y 8 hilos, despliega el servidor en una instancia cloud con al menos **4 u 8 vCPUs reales** y disco SSD local (por ejemplo AWS EC2 `c6i.2xlarge`, GCP `n2-standard-8` o Azure `F8s_v2`), manteniendo el almacenamiento y el motor en la misma instancia (*Data Localization*).

### Opción 1: Directo con JDK 21 en Linux VM
```bash
git clone <url-del-repositorio>
cd Proyecto
# Copiar tu dataset real en ./dataset/
./scripts/build.sh
./scripts/run.sh 8080
```

### Opción 2: Con Docker
```bash
docker build -t lsdfs-cloud .
docker run -d --name lsdfs-cloud \
  -p 8080:8080 \
  -v "$(pwd)/dataset:/app/dataset" \
  -v "$(pwd)/storage:/app/storage" \
  lsdfs-cloud
```

### Opción 3: GitHub Codespaces (4 u 8 vCPUs reales)
1. En GitHub, abre el repositorio y haz clic en **Code → Codespaces → `...` → New with options**.
2. Selecciona una máquina de **4-core** u **8-core** y crea el Codespace (el archivo `.devcontainer/devcontainer.json` instala Java 21 y compila automáticamente).
3. En la terminal del Codespace ejecuta:
   ```bash
   ./scripts/run.sh 8080
   ```
4. En la pestaña **Ports**, cambia la visibilidad del puerto `8080` a **Public** y abre la URL `https://...-8080.app.github.dev`.
5. Sube tu archivo `.csv` real desde el botón **Subir CSV Real** en la barra superior de la web y ejecuta los benchmarks de `INDEX()` y `PACK()`.

---

## Protocolo sugerido de benchmarks para el informe

1. Carga el dataset real en `dataset/`.
2. Ejecuta `INDEX()` con estrategia **Secuencial (1 hilo)** para fijar la línea base $T_1$.
3. Ejecuta `INDEX()` con **1 Hilo por Índice**, **ForkJoin + K-Way Merge** y **Cola Sincronizada** variando $p \in \{2, 4, 8\}$ hilos y registra *Tiempo Total*, *Response Time*, *Speedup* ($S_p = T_1 / T_p$) y *Eficiencia* ($E_p = S_p / p \times 100\%$).
4. Pulsa **Marcar 30% Eliminados (Flag=0)** y observa la fragmentación en la Metadata.
5. Ejecuta `PACK()` con **Secuencial (1 hilo)** y luego con **Paralela** ($2, 4, 8$ hilos) comparando el tiempo de compactación, *Speedup*, *I/O Throughput* (MB/s) y el porcentaje de espacio recuperado en disco.
