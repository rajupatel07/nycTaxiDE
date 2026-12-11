<div align="center">

# 🚕 nycTaxiDE — NYC Taxi End-to-End Data Engineering on Azure

### *From raw TLC trip records to analytics-ready Delta tables* ✨

![Azure](https://img.shields.io/badge/Microsoft_Azure-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Data Factory](https://img.shields.io/badge/Azure_Data_Factory-0062AD?style=for-the-badge&logo=azuredevops&logoColor=white)
![ADLS Gen2](https://img.shields.io/badge/ADLS_Gen2-3A96DD?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD4?style=for-the-badge&logo=delta&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-1B3139?style=for-the-badge&logo=databricks&logoColor=white)

</div>

---

## 📌 Table of Contents

- [🎯 Project Overview](#-project-overview)
- [🏗️ Architecture](#️-architecture)
- [📂 Data Source](#-data-source)
- [☁️ Azure Resources](#️-azure-resources)
- [🥉 Bronze — Ingestion with Data Factory](#-bronze--ingestion-with-azure-data-factory)
- [🔐 Secure Data Access with Unity Catalog](#-secure-data-access-with-unity-catalog)
- [🥈 Silver — Transformation with PySpark](#-silver--transformation-with-pyspark)
- [🥇 Gold — Delta Lake Tables](#-gold--delta-lake-tables)
- [⏳ Delta Lake Superpowers](#-delta-lake-superpowers)
- [🗂️ Repository Structure](#️-repository-structure)
- [🧠 Key Learnings](#-key-learnings)

---

## 🎯 Project Overview

> **Goal:** Build a modern, cloud-native **Medallion Architecture** (🥉 Bronze → 🥈 Silver → 🥇 Gold) that ingests **2023 NYC Green Taxi trip data** straight from the NYC TLC website, cleans and enriches it with **PySpark**, and serves it as reliable **Delta Lake** tables governed by **Unity Catalog**.

| 💡 What | 🛠️ How |
|:--|:--|
| **Ingest** raw trip files automatically | Azure Data Factory pipeline (HTTP ➜ ADLS) |
| **Store** data in layered zones | ADLS Gen2 containers: `bronze` · `silver` · `gold` |
| **Govern** secure storage access | Unity Catalog storage credential + external locations |
| **Transform** & enrich | PySpark on Databricks serverless compute |
| **Serve** analytics-ready data | Delta Lake tables in the `gold` schema |

---

## 🏗️ Architecture

```mermaid
flowchart LR
    A["🌐 NYC TLC Website<br/>2023 Trip Records"] -->|HTTP| B["🏭 Azure Data Factory<br/>Ingestion Pipeline"]
    B --> C[("🥉 BRONZE<br/>Raw Parquet & CSV")]
    C -->|PySpark| D[("🥈 SILVER<br/>Cleaned Parquet")]
    D -->|PySpark| E[("🥇 GOLD<br/>Delta Tables")]
    E --> F["📊 Analytics & Reporting"]

    subgraph ADLS["☁️ ADLS Gen2 · rs0adls0nyc0taxi"]
        C
        D
        E
    end

    G["🔐 Unity Catalog<br/>Access Connector + External Locations"] -.governs.-> ADLS
```

```
 🌐 NYC TLC  ──▶  🏭 Data Factory  ──▶  🥉 Bronze  ──▶  🥈 Silver  ──▶  🥇 Gold  ──▶  📊 Insights
                                         (raw)         (clean)        (Delta)
```

---

## 📂 Data Source

🔗 **[NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)** — official public dataset from the NYC Taxi & Limousine Commission.

| 📄 Dataset | 📝 Description | 🗃️ Format |
|:--|:--|:--:|
| 🚖 **Green Taxi Trips 2023** | Pickup/drop-off times, locations, distances, fares, tips, tolls | Parquet |
| 📍 **Taxi Zone Lookup** | `LocationID` ➜ Borough, Zone, Service Zone | CSV |
| 🧭 **Trip Type** | `1` = Street-hail · `2` = Dispatch | CSV |

---

## ☁️ Azure Resources

All resources live inside one **Resource Group** 📦:

| 🧩 Resource | 🎯 Purpose |
|:--|:--|
| 🏭 **Azure Data Factory** | Orchestrates ingestion from the TLC website into the lake |
| 🗄️ **ADLS Gen2** (`rs0adls0nyc0taxi`) | Data lake with `bronze`, `silver`, `gold` containers |
| 🔑 **Access Connector for Azure Databricks** | Managed identity that lets Databricks reach the lake securely |
| ⚡ **Azure Databricks Workspace** | PySpark processing, Unity Catalog, Delta Lake |

---

## 🥉 Bronze — Ingestion with Azure Data Factory

🏭 A **Data Factory pipeline** pulls the 2023 trip files **directly from the NYC TLC website** and lands them in the `bronze` container — no manual downloads! 🙌

```
📁 bronze/
 ├── 📁 trip2023data/   ➜ monthly green taxi Parquet files (nested folders)
 ├── 📁 trip_type/      ➜ trip_type.csv
 └── 📁 trip_zone/      ➜ taxi_zone_lookup.csv
```

---

## 🔐 Secure Data Access with Unity Catalog

Instead of hard-coding secrets in `spark.conf`, access is governed centrally by **Unity Catalog** — which also works on **serverless compute** ⚡.

| 🔒 Object | 📛 Name | 🎯 Points to |
|:--|:--|:--|
| Storage Credential | `nyc_taxi_cred` | Access Connector (managed identity) |
| External Location | `nyctaxiextloc` | `abfss://bronze@...` |
| External Location | `nyctaxi_silver` | `abfss://silver@...` |
| External Location | `nyctaxi_gold` | `abfss://gold@...` |

✅ No keys. No secrets in notebooks. Just clean, auditable access.

---

## 🥈 Silver — Transformation with PySpark

📓 Notebook: `notebooks/nycTaxi/nb_silver`

| 📄 Dataset | 🔄 Transformations | 💾 Output |
|:--|:--|:--|
| 🧭 **Trip Type** | ✏️ Renamed `description` ➜ `tripDestination` | `silver/tripType` |
| 📍 **Trip Zone** | ✂️ Split `Zone` on `/` into `zone1` & `zone2` | `silver/tripZone` |
| 🚖 **Trips 2023** | 📐 Explicit schema · 🔁 `recursiveFileLookup` for nested folders · 📅 derived date parts · 🎯 selected key columns (`VendorID`, `PULocationID`, `DOLocationID`, `fare_amount`, `total_amount`) | `silver/trips2023Data` |

🛠️ **PySpark highlights:** `withColumnRenamed` · `split` · `get` · `to_date` · `month` · `year` · `select`

---

## 🥇 Gold — Delta Lake Tables

📓 Notebook: `notebooks/nycTaxi/nb_gold`

Silver Parquet data is promoted to **Delta tables** registered in the `gold` schema and stored in the `gold` container 💎:

| 🏷️ Table | 📝 Content |
|:--|:--|
| `gold.tripZone` | 📍 Taxi zone dimension |
| `gold.tripType` | 🧭 Trip type dimension |
| `gold.trips2023Data` | 🚖 Trip fact data |

---

## ⏳ Delta Lake Superpowers

Hands-on exploration of what makes Delta Lake special 🦸:

| ⚙️ Feature | 🧪 What I did |
|:--|:--|
| ✏️ **DML support** | `UPDATE` and `DELETE` directly on lake tables |
| 📜 **Versioning** | `DESCRIBE HISTORY` to inspect every change |
| ⏪ **Time Travel** | `RESTORE TABLE ... TO VERSION AS OF 0` to roll back |
| 🔒 **ACID transactions** | Reliable, consistent writes with `overwrite` mode |

---

## 🗂️ Repository Structure

```
📦 nycTaxiDE
 ├── 📄 README.md
 ├── 📁 rawData/
 │    ├── 📍 taxi_zone_lookup.csv
 │    └── 🧭 trip_type.csv
 └── 📁 notebooks/
      └── 📁 nycTaxi/
           ├── 🥈 nb_silver   ➜ Bronze → Silver transformations
           └── 🥇 nb_gold     ➜ Silver → Gold Delta tables + Delta Lake features
```

---

## 🧠 Key Learnings

- 🏛️ Designing a **Medallion Architecture** end to end
- 🏭 Automating ingestion from a public website with **Azure Data Factory**
- 🔐 Replacing secret-based access with **Unity Catalog** credentials & external locations
- ⚡ Running PySpark on **Databricks serverless** compute
- 🔁 Reading nested folder structures with `recursiveFileLookup`
- 💎 Building and managing **Delta Lake** tables with versioning and time travel

---

<div align="center">

### ⭐ If you found this project useful, give it a star! ⭐

**Built with ❤️ by [rajupatel07](https://github.com/rajupatel07)**

🚕 💨 *Happy Data Engineering!*

</div>