import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SID = int(os.environ.get("W4_SID", "2026201201"))
BASE_URL = os.environ.get("W4_BASE_URL", "http://localhost:8000/v1/readings")
PER_PAGE = int(os.environ.get("W4_PER_PAGE", "20"))

# retry parametrleri: muhafizede muellim bunlari deyise biler
MAX_ATTEMPTS = int(os.environ.get("W4_MAX_ATTEMPTS", "6"))
BASE_DELAY = float(os.environ.get("W4_BASE_DELAY", "0.5"))
MAX_DELAY = float(os.environ.get("W4_MAX_DELAY", "8"))
TIMEOUT = (float(os.environ.get("W4_CONNECT_TIMEOUT", "3")), float(os.environ.get("W4_READ_TIMEOUT", "10")))

PM25_LIMIT = 35

# data qovlugu: Airflow-u ayri muhitde isletdikde W4_DATA_DIR ile deyisdirilir
DATA = Path(os.environ.get("W4_DATA_DIR", ROOT / "data"))
BRONZE = DATA / "bronze"
SILVER = DATA / "silver"
GOLD = DATA / "gold"
DB_PATH = DATA / "warehouse" / f"gold_{SID}.sqlite"
LOG_FILE = ROOT / "logs" / "pipeline.log"
RESULTS = ROOT / "results"
