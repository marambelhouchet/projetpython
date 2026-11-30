HOST = "127.0.0.1"
UDP_PORT = 9999           
TCP_PORT = 8888          

MODE = "threads"           
WORKERS = None             
MAX_OPERATORS = 5          
BATCH_SIZE = 200           
BATCH_TIMEOUT = 1.0       
WORK_FACTOR = 300          

REPORT_INTERVAL = 60       
REPORT_FILE = "rapports.txt"
LOG_FILE = "server.log"

NB_SENSORS = 12
SENSOR_INTERVAL = 1.0     
SPIKE_PERCENT = 5        

LLM_ON = True
GEMINI_MODEL = "gemini-3.5-flash-lite"   
LLM_TIMEOUT = 30           
LLM_MAX_TOKENS = 2048
LLM_MIN_INTERVAL = 6.0      
LLM_ALERT_INTERVAL = 30     
LLM_MIN_ALERTS = 5         


def lire_cle():
    """Lit la ligne GEMINI_API_KEY=... du fichier .env."""
    try:
        with open(".env", "r", encoding="utf-8") as f:
            for ligne in f:
                parties = ligne.split("=", 1)
                if len(parties) == 2 and parties[0].strip() == "GEMINI_API_KEY":
                    return parties[1].strip().strip('"').strip("'")
    except FileNotFoundError:
        pass
    return ""


GEMINI_API_KEY = lire_cle()

THRESHOLDS = {
    "temperature": 40.0,   # °C
    "co2": 1000.0,         # ppm
    "pm25": 50.0,          # µg/m3
    "noise": 85.0,         # dB
    "traffic": 120.0,      # véhicules/min
    "water_level": 4.0,    # m
}
CRITICAL_RATIO = 1.25      

PROFILES = {
    "temperature": (28, 5),
    "co2": (700, 120),
    "pm25": (30, 8),
    "noise": (65, 7),
    "traffic": (70, 20),
    "water_level": (2.5, 0.5),
}