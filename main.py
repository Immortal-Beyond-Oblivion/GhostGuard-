import typer
import requests
import time
import sqlite3
from rich.console import Console
from rich.table import Table
from db import init_db, log_requests

app = typer.Typer(help = "GhostGuard: CLI Network Monitor")
console = Console()

@app.command()
def init():
    """ Initialise GhostGuard DevSecOps CLI Network Monitor """
    init_db()
    console.print("[bold green]GhostGuard Database initialized successfully.[/bold green]")

@app.command()
def ping(url: str):
    """ Pings a URL, measures latency, and logs the result. """
    console.print(f"[bold blue]Pinging {url}...[/bold blue]")

    try:
        start_time = time.time()
        response = requests.get(url, timeout = 5)
        latency = round((time.time() - start_time) * 1000, 2)

        #Log Results
        log_requests(url, response.status_code, latency)

        if response.status_code == 200:
            console.print(f"[bold green]SUCCESS:[/bold green] {response.status_code} OK | Latency: {latency} ms")
        else:
            console.print(f"[bold red]WARNING:[/bold red] Status Code {response.status_code} | Latency: {latency} ms")
    except requests.exceptions.RequestException  as e:
        log_requests(url, 0, 0.0) #network fails log a 0 status code and 0 latency
        console.print(f"[bold red]ERROR:[/bold red] Failed to reach {url}. Exception: {e}")

@app.command()
def audit():
    """ Audit logs to find anamolies (Errors, 404s, or High Latency) """
    conn = sqlite3.connect("ghostguard.db")
    cursor = conn.cursor()
    cursor.execute("SELECT * FROM logs WHERE status_code!= 200 OR latency > 500")
    rows = cursor.fetchall()
    if not rows:
        console.print("[bold green]No anamalies detected. Network is healthy.[/bold green]")
        return

    table = Table(title = "GhostGuard Security & Health Audit (Anamolies)")
    table.add_column("ID", justify = "right", style = "cyan")
    table.add_column("Timestamp", style = "magenta")
    table.add_column("URL", style = "blue")
    table.add_column("Status", styles = "red")
    table.add_column("Latency (ms)", style = "yellow")
    
    for row in rows:
        table.add_row(str(row), row[1], row[2], str(row[3]), str(row[4]))

    console.print(table)
    conn.close()


if __name__ == "__main__":
    app()
