import sqlite3
from datetime import datetime

DB_NAME = "ghostguard.db"

def init_db():
    """ Creates database and tables if they don't exist. """
    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            url TEXT,
            status_code INTEGER,
            latency REAL
            )
        ''')
    conn.commit()
    conn.close()

def log_requests(url: str, status_code: int, latency: float):
    """ Inserts a new network ping record into the database. """
    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    timestamp = datetime.now().isoformat()
    cursor.execute('''
        INSERT INTO logs (timestamp, url, status_code, latency) VALUES (?,?,?,?) ''',
                   (timestamp, url, status_code, latency))
    conn.commit()
    conn.close()
