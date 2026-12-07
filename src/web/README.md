# User web (isolated from the original project flow)

This is a separate React/Vite frontend and FastAPI service. It does not replace or modify the Streamlit reporting dashboard, the Bronze-to-Silver ETL, model training, or the batch pipeline entrypoints. It reads the existing Silver/Gold outputs and stores newly registered profiles/ratings in a separate SQLite file: `data/user_app.sqlite3`.

## Run locally

From the repository root, install the web-only dependencies and start the API:

```powershell
python -m pip install -r requirements-web.txt
python -m uvicorn src.web.api:app --reload --port 8000
```

In a second terminal:

```powershell
cd frontend
npm install
npm run dev
```

Open `http://localhost:5173`. Existing accounts are IDs represented in the Gold recommendations. New accounts receive a numeric ID; their profile and ratings stay in the local SQLite database. An existing user sees Spark ALS recommendations; a new user sees highly rated community films. History is based on submitted ratings because MovieLens does not contain watch-event data.

ID-only login is for a local class demo and does not establish a secure identity for a public service.
