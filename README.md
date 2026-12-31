# reborn-hello

Railway-hosted browser calling loop that drives the remote Chromium CDP gateway on `reborn`
(AWS-style flow: `POST /v1/sessions` -> `playwright.chromium.connect_over_cdp(wss)` -> `DELETE /v1/sessions/<sid>`).

reborn gateway is exposed publicly via Tailscale Funnel:

- control: `https://reborn.tail6b62cc.ts.net` -> `100.89.139.11:18996`
- CDP WS: `wss://reborn.tail6b62cc.ts.net:8443` -> `100.89.139.11:18997`

## Railway env vars

| Variable | Description |
| --- | --- |
| `REBORN_CDP_TOKEN` | Bearer token for the reborn CDP gateway (required, set in Railway, not in git) |
| `REBORN_CONTROL_URL` | default `https://reborn.tail6b62cc.ts.net` |
| `REBORN_WS_BASE` | default `wss://reborn.tail6b62cc.ts.net:8443` |
| `LOOP_ENABLED` | default `1`; set `0` to disable background loop |
| `LOOP_INTERVAL_S` | background loop interval seconds (default `300`) |
| `LOOP_TARGET_URL` | page visited every cycle (default `https://api.ipify.org?format=json`) |
| `RUNNER_ID` | gateway runner label (default `railway-loop`) |
| `LOOP_API_TOKEN` | optional Bearer token required by `POST /loop` |

## Endpoints

- `GET /` - liveness summary
- `GET /healthz`
- `GET /status` - loop stats and recent cycles
- `GET /gateway/health` - proxied reborn gateway health
- `POST /loop` - run one browser cycle synchronously and return the result
