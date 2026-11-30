install: ; pip install -r requirements.txt && cp -n .env.example .env
# rustfs:  ; bash scripts/start_rustfs.sh
run:     ; uv run python run.py
events:  ; curl -s -X POST localhost:8002/invoke/mobile_events -H 'content-type: application/json' -d '{"count":50}'
pipeline:; curl -s -X POST localhost:8001/jobs/run
sync:    ; uv run python -m reverse_etl.sync --all
clean:   ; rm -rf data/cdp.duckdb* data/*.db data/objectstore
