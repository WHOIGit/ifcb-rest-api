# IFCB REST API

REST services for accessing IFCB (Imaging FlowCytobot) data.

This repository currently contains one service:

| Service | Directory | What it serves |
|---------|-----------|----------------|
| Raw data service | [`raw/`](raw/) | Raw IFCB bin files (`.hdr`, `.adc`, `.roi`), bin archives, ROI ID lists, header metadata, and individual or archived ROI images |

The service is built with FastAPI. IFCB file parsing and storage access come from [ifcbkit](https://github.com/WHOIGit/ifcbkit); token authentication comes from [amplify-auth](https://github.com/WHOIGit/amplify-auth).

## Quick start

See [`raw/README.md`](raw/README.md) for configuration, endpoints, and deployment. In short:

```bash
cd raw
cp /path/to/your.env .env   # see raw/README.md for variables
docker compose up -d
```

API documentation is served at `http://localhost:8001/docs` once the service is running.

## Docker image

CI publishes the raw data service image to `ghcr.io/whoigit/ifcb-rest-api/raw-data-service` on every push to `main` and on `v*` tags. See [`raw/README.md`](raw/README.md#docker-image) for the tag scheme.

## License

MIT. See [LICENSE](LICENSE).
