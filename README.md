# End-to-End Weather Data Pipeline Multi-Kota Jabodetabek

Tugas Akhir Mata Kuliah **Rekayasa Data** — Pipeline ETL (*Extract, Transform, Load*) otomatis untuk mengumpulkan, membersihkan, mengklasifikasikan, dan menyimpan data cuaca per jam wilayah **Jabodetabek** (Jakarta, Bogor, Depok, Tangerang, Bekasi) menggunakan **Python**, **Pandas**, **Prefect**, dan **SQLite**.

---

## 1. Sumber Data & Struktur Proyek

- **Sumber Data**: [Open-Meteo Weather Forecast API](https://api.open-meteo.com/v1/forecast) (`https://api.open-meteo.com/v1/forecast`)
- **Parameter API**: `hourly=temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m`, `timezone=Asia/Jakarta`, `past_days=30`, `forecast_days=7`, `format=csv`
- **Lokasi Target**: Jakarta (`-6.20, 106.85`), Bogor (`-6.60, 106.80`), Depok (`-6.40, 106.82`), Tangerang (`-6.18, 106.63`), Bekasi (`-6.24, 106.99`)

```text
          prefect-weather-data-pipeline/
          ├── data/
          │   ├── raw/
          │   │   └── weather_raw.csv        # Bukti dataset awal (raw dataset)
          │   ├── processed/
          │   │   └── weather_clean.csv      # Bukti dataset hasil transformasi
          │   └── weather.db                 # Database SQLite (tabel: weather_jabodetabek)
          ├── flows/
          │   └── weather_pipeline.py        # @flow utama orkestrasi Extract -> Transform -> Load
          ├── src/
          │   ├── __init__.py                # Inisialisasi package src
          │   ├── extract.py                 # @task penarikan data Open-Meteo API
          │   ├── transform.py               # @task validasi, cleaning, klasifikasi, agregasi & simpan CSV
          │   └── load.py                    # @task pemuatan dataset bersih ke SQLite
          ├── deploy.py                      # Konfigurasi deployment & jadwal harian Prefect
          ├── requirements.txt               # Daftar library inti (prefect, pandas, requests)
          ├── .gitignore                     # Aturan file yang diabaikan Git
          └── README.md                      # Dokumentasi proyek
```

---

## 2. Diagram Arsitektur dan Alur Data Pipeline

```text
                    +-------------------------------------------------------------------+
                    |               PREFECT FLOW (flows/weather_pipeline.py)            |
                    |        Jadwal Harian Cron: "0 6 * * *" (Asia/Jakarta)             |
                    +-------------------------------------------------------------------+
                                                      |
                                                      v
                    +-------------------------------------------------------------------+
                    | 1. EXTRACT (src/extract.py)                                       |
                    |    @task(retries=2, retry_delay_seconds=5)                        |
                    |    - Open-Meteo API (format=csv, skiprows=2, Asia/Jakarta)        |
                    |    - try-except HTTP/koneksi untuk 5 kota Jabodetabek             |
                    |    - Output: data/raw/weather_raw.csv                             |
                    +-------------------------------------------------------------------+
                                                      |
                                                      v
                    +-------------------------------------------------------------------+
                    | 2. TRANSFORM (src/transform.py)                                   |
                    |    @task                                                          |
                    |    - Validasi kolom wajib, konversi datetime & tipe numerik       |
                    |    - Deduplikasi ["kota", "time"] & penanganan missing values     |
                    |    - Kolom 'kategori_cuaca' (Cerah/Berawan/Hujan Ringan/Lebat)    |
                    |    - Agregasi harian: 'avg_temp_daily', 'total_precipitation_daily'|
                    |    - Output: data/processed/weather_clean.csv                     |
                    +-------------------------------------------------------------------+
                                                      |
                                                      v
                    +-------------------------------------------------------------------+
                    | 3. LOAD (src/load.py)                                             |
                    |    @task                                                          |
                    |    - Muat ke SQLite (data/weather.db -> tabel weather_jabodetabek)|
                    |    - Verifikasi log jumlah baris tersimpan di database            |
                    +-------------------------------------------------------------------+
```

---

## 3. Dokumentasi Proses Extract, Transform, dan Load

1. **Extract (`src/extract.py`)**
   - Mengambil data cuaca per jam dari `https://api.open-meteo.com/v1/forecast` untuk 5 kota Jabodetabek dengan `try-except` penanganan `requests.RequestException`, retry otomatis (`retries=2, retry_delay_seconds=5`), dan logging (`get_run_logger()`).
   - Membaca CSV dengan `skiprows=2`, menambahkan kolom `kota`, dan menyimpan salinan mentah ke `data/raw/weather_raw.csv`.
2. **Transform (`src/transform.py`)**
   - Memvalidasi kolom wajib dan mengonversi tipe data (`pd.to_datetime` untuk `time` serta `pd.to_numeric` untuk metrik cuaca).
   - Menghapus duplikat berdasarkan `["kota", "time"]` dan menangani nilai kosong (`fillna(0.0)` / `ffill().bfill()`).
   - Mengklasifikasikan `kategori_cuaca` (`Cerah`, `Berawan`, `Hujan Ringan`, `Hujan Lebat`) dan menghitung agregasi harian per kota (`avg_temp_daily`, `total_precipitation_daily`), lalu menyimpan hasilnya ke `data/processed/weather_clean.csv`.
3. **Load (`src/load.py`)**
   - Memuat dataset bersih ke tabel `weather_jabodetabek` pada database SQLite `data/weather.db` menggunakan `sqlite3` dan `df.to_sql(..., if_exists="replace", index=False)`, lalu mencatat jumlah baris terverifikasi dari tabel database.

---

## 4. Bukti Dataset Awal, Dataset Bersih & Database SQLite

- **Raw Dataset**: `data/raw/weather_raw.csv`
- **Processed Dataset**: `data/processed/weather_clean.csv`
- **Database SQLite**: `data/weather.db` (tabel `weather_jabodetabek`)

| Kolom Output | Keterangan |
| :--- | :--- |
| `kota` | Nama kota (`Jakarta`, `Bogor`, `Depok`, `Tangerang`, `Bekasi`) |
| `time` | Timestamp per jam (`Asia/Jakarta`) |
| `temperature_2m` | Suhu udara (°C) |
| `relative_humidity_2m` | Kelembapan relatif (%) |
| `precipitation` | Curah hujan per jam (mm) |
| `wind_speed_10m` | Kecepatan angin (km/h) |
| `kategori_cuaca` | `Cerah`, `Berawan`, `Hujan Ringan`, atau `Hujan Lebat` |
| `avg_temp_daily` | Rata-rata suhu harian per kota (°C) |
| `total_precipitation_daily` | Total curah hujan harian per kota (mm) |

Perintah untuk memeriksa isi tabel SQLite sebagai bukti database:
```bash
python -c "import sqlite3, pandas as pd; conn = sqlite3.connect('data/weather.db'); print(pd.read_sql('SELECT kota, COUNT(*) AS total_baris, ROUND(AVG(avg_temp_daily), 2) AS rata_suhu FROM weather_jabodetabek GROUP BY kota', conn))"
```

---

## 5. Cara Menjalankan Pipeline Secara Lokal

### Instalasi Virtual Environment

**Windows (PowerShell):**
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

**Linux / macOS:**
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Menjalankan Flow Lokal
```bash
python flows/weather_pipeline.py
```

---

## 6. Deployment, Scheduling, dan Monitoring Prefect Dashboard

1. **Terminal 1 — Jalankan Prefect Server:**
   ```bash
   prefect server start
   ```
   Dashboard Prefect dapat diakses di `http://127.0.0.1:4200`.

2. **Terminal 2 — Buat Work Pool & Daftarkan Deployment (`deploy.py`):**
   ```powershell
   $env:PREFECT_API_URL = "http://127.0.0.1:4200/api"
   prefect work-pool create default-pool --type process
   python deploy.py
   ```
   *(Di Linux/macOS gunakan `export PREFECT_API_URL="http://127.0.0.1:4200/api"`)*

3. **Terminal 3 — Jalankan Prefect Worker:**
   ```powershell
   $env:PREFECT_API_URL = "http://127.0.0.1:4200/api"
   prefect worker start --pool default-pool
   ```

4. **Memicu Deployment Secara Manual (untuk pengujian & screenshot dashboard):**
   ```bash
   prefect deployment run "jabodetabek-weather-pipeline/jabodetabek-weather-daily"
   ```

### Checklist Bukti Laporan Akhir Proyek
1. Source code Python & implementasi Prefect (`src/`, `flows/weather_pipeline.py`, `deploy.py`)
2. Dataset awal (`data/raw/weather_raw.csv`)
3. Dataset hasil transformasi (`data/processed/weather_clean.csv` & query `data/weather.db`)
4. Diagram arsitektur & alur data pipeline (Bagian 2 di atas)
5. Dokumentasi proses Extract, Transform, dan Load (Bagian 3 di atas)
6. Bukti implementasi Flow, Task, dependency, dan parameter (log eksekusi `flows/weather_pipeline.py`)
7. Bukti deployment & konfigurasi scheduling (`deploy.py` & tab **Deployments** di Prefect UI)
8. Screenshot Prefect Dashboard yang menunjukkan hasil monitoring workflow (tab **Flow Runs** & grafik **Task Runs**)

---

## 7. Pembagian Peran Anggota Kelompok (Kelompok 3)

| No | Nama Anggota | NIM | Peran | Tanggung Jawab |
| :---: | :--- | :--- | :--- | :--- |
| 1 | Daffa Adriansyah | 2510514033 | **Extract Engineer** | Mengembangkan `src/extract.py` (integrasi Open-Meteo API, loop 5 kota, retry, raw CSV). |
| 2 | Muhammad Farand Danendra | 2510514025 | **Transform Engineer** | Mengembangkan `src/transform.py` (validasi, deduplikasi, missing values, kategori cuaca, agregasi harian). |
| 3 | Benaya Alexander Manuel | 2510514007 | **Load & Database Engineer** | Mengembangkan `src/load.py` (pemuatan & verifikasi tabel SQLite `weather_jabodetabek`). |
| 4 | Ziohamdan Putra Yudhana | 2510514012 | **Orchestration Engineer** | Mengembangkan `flows/weather_pipeline.py` (alur `@flow`, parameter, dependency, dan error handling). |
| 5 | Abimanyu Daffa Saputra | 2510514032 | **Deployment & Scheduling** | Mengembangkan `deploy.py` (konfigurasi deployment Prefect, jadwal Cron, work pool, dan worker). |
| 6 | Irsyad Fadhil | 2510514034 | **QA & Testing Engineer** | Pengujian end-to-end pipeline, validasi data output CSV/SQLite, serta bukti screenshot Prefect Dashboard. |
| 7 | Bramantyo Danadyaksa Wibawanto | 2510514008 | **Documentation & Report Lead** | Menyusun `README.md`, diagram arsitektur, dan kompilasi laporan akhir proyek. |
