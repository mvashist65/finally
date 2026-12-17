# FinAlly — AI Trading Workstation

A visually stunning AI-powered trading workstation that streams live market data, simulates portfolio trading, and integrates an LLM chat assistant that can analyze positions and execute trades via natural language.

Built entirely by coding agents as a capstone project for an agentic AI coding course.

## Features

- **Live price streaming** via SSE with green/red flash animations
- **Simulated portfolio** — $10k virtual cash, market orders, instant fills
- **Portfolio visualizations** — heatmap (treemap), P&L chart, positions table
- **AI chat assistant** — analyzes holdings, suggests and auto-executes trades
- **Watchlist management** — track tickers manually or via AI
- **Dark terminal aesthetic** — Bloomberg-inspired, data-dense layout

## Architecture

Single Docker container serving everything on port 8000:

- **Frontend**: Next.js (static export) with TypeScript and Tailwind CSS
- **Backend**: FastAPI (Python/uv) with SSE streaming
- **Database**: SQLite with lazy initialization
- **AI**: LiteLLM → OpenRouter (Cerebras inference) with structured outputs
- **Market data**: Built-in GBM simulator (default) or Massive API (optional)

## Quick Start

Requires Docker.

```bash
cp .env.example .env          # then add your OPENROUTER_API_KEY

./scripts/start_mac.sh        # macOS / Linux — builds on first run, opens http://localhost:8000
./scripts/stop_mac.sh         # stop (your data is kept)
```

Windows (PowerShell): `.\scripts\start_windows.ps1` and `.\scripts\stop_windows.ps1`.

Options: `--build` forces an image rebuild, `--no-open` skips opening the browser. The scripts are
safe to re-run. The portfolio lives in the `finally-data` Docker volume; `docker volume rm finally-data`
resets it.

Without the scripts:

```bash
docker build -t finally .
docker run -d --name finally -v finally-data:/app/db -p 8000:8000 --env-file .env finally
# or: docker compose up --build -d
```

No API key? Set `LLM_MOCK=true` in `.env` and the chat returns canned responses.

## Environment Variables

| Variable | Required | Description |
|---|---|---|
| `OPENROUTER_API_KEY` | Yes | OpenRouter API key for AI chat |
| `MASSIVE_API_KEY` | No | Massive (Polygon.io) key for real market data; omit to use simulator |
| `LLM_MOCK` | No | Set `true` for deterministic mock LLM responses (testing) |

## Project Structure

```
finally/
├── frontend/           # Next.js static export (built into the image)
├── backend/            # FastAPI uv project (app/, tests/)
├── planning/           # Project documentation and agent contracts
├── scripts/            # Start/stop helpers (macOS/Linux + Windows)
├── test/               # Playwright E2E tests
├── db/                 # Default SQLite location for local (non-Docker) runs
├── Dockerfile          # Multi-stage build: Node 20 → Python 3.12
└── docker-compose.yml  # Optional wrapper around the same container
```

In the container the backend lives at `/app`, the frontend export at `/app/static`, and SQLite at
`/app/db/finally.db` on the `finally-data` volume.

## Development

```bash
cd backend && uv sync --extra dev && uv run pytest               # backend tests
cd backend && uv run uvicorn app.main:app --reload --port 8000   # API on :8000
cd frontend && npm install && npm run build                      # static export → frontend/out
```

## License

See [LICENSE](LICENSE).
