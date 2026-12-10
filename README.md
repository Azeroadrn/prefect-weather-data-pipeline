# End-to-End Weather Data Pipeline Multi-Kota Jabodetabek

Tugas Akhir Mata Kuliah **Rekayasa Data** — Implementasi pipeline ETL (Extract, Transform, Load) otomatis untuk mengumpulkan, membersihkan, mengklasifikasikan, dan menyimpan data cuaca per jam wilayah **Jabodetabek** (Jakarta, Bogor, Depok, Tangerang, Bekasi) menggunakan **Python, Pandas, Prefect, dan SQLite**.

---

## Ringkasan Eksekutif (Executive Summary)

Pipeline data cuaca Jabodetabek telah berhasil dibangun, diorkestrasi, dan diuji secara end-to-end. Sistem secara otomatis menarik data meteorologi per jam dari **Open-Meteo Weather Forecast API** untuk 5 kota di wilayah Jabodetabek dengan rentang waktu 30 hari historis dan 7 hari prakiraan (`past_days=30`, `forecast_days=7`). 

Dari total **4.440 baris data mentah** (raw records) yang ditarik, seluruh data berhasil melewati tahap validasi skema, standardisasi tipe data, pengecekan duplikasi, pengayaan kategori cuaca, serta agregasi metrik harian tanpa kehilangan informasi (**100% kelengkapan data**), dan termuat secara terstruktur ke dalam basis data relasional SQLite (`data/weather.db`).

---

## 1. Sumber Data & Arsitektur Pipeline

- **Sumber Data:** Open-Meteo Weather Forecast API (`https://api.open-meteo.com/v1/forecast`)
- **Parameter API:** `hourly=temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m`, `timezone=Asia/Jakarta`, `past_days=30`, `forecast_days=7`, `format=csv`
- **Lokasi Target:** Jakarta (`-6.20, 106.85`), Bogor (`-6.60, 106.80`), Depok (`-6.40, 106.82`), Tangerang (`-6.18, 106.63`), Bekasi (`-6.24, 106.99`)

### Alur Kerja Orkestrasi (Prefect Flow)

```text
+-----------------------------------------------------------------------+
|                PREFECT FLOW (flows/weather_pipeline.py)               |
|               Jadwal Harian Cron: "0 6 * * *" (Asia/Jakarta)          |
+-----------------------------------------------------------------------+
                                    |
                                    v
+-----------------------------------------------------------------------+
| 1. EXTRACT (src/extract.py)                                           |
|    @task(retries=2, retry_delay_seconds=5)                            |
|    - Penarikan API Open-Meteo (5 kota Jabodetabek) + try-except       |
|    - Output: data/raw/weather_raw.csv (4.440 baris)                   |
+-----------------------------------------------------------------------+
                                    |
                                    v
+-----------------------------------------------------------------------+
| 2. TRANSFORM (src/transform.py)                                       |
|    @task                                                              |
|    - Validasi kolom, konversi datetime & numerik                      |
|    - Deduplikasi ["kota", "time"] & penanganan missing values         |
|    - Klasifikasi 'kategori_cuaca' & agregasi harian per kota          |
|    - Output: data/processed/weather_clean.csv (4.440 baris)           |
+-----------------------------------------------------------------------+
                                    |
                                    v
+-----------------------------------------------------------------------+
| 3. LOAD (src/load.py)                                                 |
|    @task                                                              |
|    - Pemuatan ke SQLite (data/weather.db -> tabel weather_jabodetabek)|
|    - Verifikasi jumlah baris tersimpan di database (4.440 baris)      |
+-----------------------------------------------------------------------+
```

---

## 2. Hasil Pengujian & Verifikasi Data Pipeline

### A. Ringkasan Metrik Pemrosesan ETL

| Tahapan Pipeline | Artefak Output | Jumlah Baris | Status Validasi |
| :--- | :--- | :---: | :--- |
| **Extract** | `data/raw/weather_raw.csv` | 4.440 | Berhasil ditarik (888 jam × 5 kota) |
| **Transform** | `data/processed/weather_clean.csv` | 4.440 | Lolos validasi skema, 0 duplikat, 0 null |
| **Load** | `data/weather.db` (`weather_jabodetabek`) | 4.440 | Terverifikasi melalui query SQLite |

### B. Ringkasan Hasil Analisis Cuaca Wilayah Jabodetabek

Berdasarkan hasil query pada tabel `weather_jabodetabek` selama periode observasi (37 hari / 888 jam per kota), diperoleh ringkasan statistik sebagai berikut:

| Kota | Rata-Rata Suhu (`°C`) | Total Akumulasi Curah Hujan (`mm`) | Karakteristik Dominan |
| :--- | :---: | :---: | :--- |
| **Jakarta** | 28,22 | 303,0 | Suhu rata-rata tertinggi |
| **Bekasi** | 28,16 | 336,9 | Suhu hangat dengan hujan moderat |
| **Tangerang** | 27,79 | 374,4 | Curah hujan menengah-tinggi |
| **Depok** | 27,30 | 398,8 | Akumulasi curah hujan tertinggi |
| **Bogor** | 27,08 | 381,3 | Suhu rata-rata paling sejuk |

**Distribusi Klasifikasi Kondisi Cuaca (Total 4.440 Observasi Jam):**
- **Hujan Ringan:** 2.024 jam (45,59%)
- **Berawan:** 1.857 jam (41,82%)
- **Cerah:** 521 jam (11,73%)
- **Hujan Lebat:** 38 jam (0,86%)

---

## 3. Bukti Eksekusi Database & Monitoring Prefect

### A. Verifikasi Penyimpanan Database SQLite
Pengujian pemuatan data ke tabel `weather_jabodetabek` menunjukkan seluruh 4.440 rekaman berhasil disimpan dengan tipe data yang sesuai (`TEXT`, `REAL`, `INTEGER`).

![Verifikasi Database SQLite](assets/sqlite_verification.png)

### B. Dokumentasi Pengujian, Orkestrasi & Deployment Prefect
Pipeline telah diuji secara end-to-end serta didaftarkan menggunakan `deploy.py` pada work pool `default-pool` dengan jadwal otomatis setiap pukul 06.00 WIB (`0 6 * * *`) dan berhasil dieksekusi dengan status **Completed**.

![Bukti Pengujian 1](assets/proof1.jpeg)
![Bukti Pengujian 2](assets/proof2.jpeg)
![Bukti Pengujian 3](assets/proof3.jpeg)
![Bukti Pengujian 4](assets/proof4.jpeg)
![Bukti Pengujian 5](assets/proof5.jpeg)
![Bukti Pengujian 6](assets/proof6.jpeg)
![Bukti Pengujian 7](assets/proof7.jpeg)
![Bukti Pengujian 8](assets/proof8.jpeg)
![Bukti Pengujian 9](assets/proof9.jpeg)

---

## 4. Cara Menjalankan Pipeline Secara Lokal

1. **Aktivasi Environment & Instalasi Dependensi:**
   ```bash
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```
2. **Menjalankan Alur ETL Lokal:**
   ```bash
   python flows/weather_pipeline.py
   ```
3. **Menjalankan Prefect Server & Deployment:**
   ```bash
   prefect server start
   python deploy.py
   prefect worker start --pool default-pool
   ```

---

## 5. Pembagian Peran Anggota Kelompok (Kelompok 3)

| No | Nama Anggota | NIM | Peran | Tanggung Jawab |
| :--- | :--- | :---: | :--- | :--- |
| 1 | Daffa Adriansyah | 2510514033 | Extract Engineer | Mengembangkan `src/extract.py` (integrasi Open-Meteo API, loop 5 kota, retry, raw CSV). |
| 2 | Muhammad Farand Danendra | 2510514025 | Transform Engineer | Mengembangkan `src/transform.py` (validasi, deduplikasi, missing values, kategori cuaca, agregasi harian). |
| 3 | Benaya Alexander Manuel | 2510514007 | Load & Database Engineer | Mengembangkan `src/load.py` (pemuatan & verifikasi tabel SQLite `weather_jabodetabek`). |
| 4 | Ziohamdan Putra Yudhana | 2510514012 | Orchestration Engineer | Mengembangkan `flows/weather_pipeline.py` (alur `@flow`, parameter, dependency, dan error handling). |
| 5 | Abimanyu Daffa Saputra | 2510514032 | Deployment & Scheduling | Mengembangkan `deploy.py` (konfigurasi deployment Prefect, jadwal Cron, work pool, dan worker). |
| 6 | Irsyad Fadhil | 2510514034 | QA & Testing Engineer | Pengujian end-to-end pipeline, validasi data output CSV/SQLite, serta bukti screenshot Prefect Dashboard. |
| 7 | Bramantyo Danadyaksa Wibawanto | 2510514008 | Documentation & Report Lead | Menyusun `README.md`, diagram arsitektur, dan kompilasi laporan akhir proyek. |