# 45 Minute

Duplicate of [DhruvitV9/SimpleXi](https://github.com/DhruvitV9/SimpleXi), renamed to **45 Minute**.

GitHub repository names cannot contain spaces, so this repository is named
`45-Minute` (`DhruvitV9/45-Minute`); the app itself is titled “45 Minute”.

Indian F&O Market Intelligence: pre-market sector and stock scoring dashboard,
served by a zero-dependency Node.js server (`server.js`) using Upstox data.

## Run

```bash
npm start          # or: node server.js
```

Environment variables:

- `PORT` — port to listen on (default `3000`)
- `UPSTOX_ANALYTICS_TOKEN` — Upstox access token for market data
- `DASHBOARD_PASSWORD` — optional; enables HTTP basic auth for the whole site

Deployable on Render via `render.yaml`.
