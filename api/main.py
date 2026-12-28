import json
from pathlib import Path
from fastapi import FastAPI

app = FastAPI(title='Public Transport Routes API')

ROUTES_FILE = (
    Path(__file__).resolve().parents[1]
    / 'data' / 'source' / 'routes.json'
)


@app.get('/routes')
def get_routes():
    with ROUTES_FILE.open('r', encoding='utf-8') as f:
        routes = json.load(f)

    return routes