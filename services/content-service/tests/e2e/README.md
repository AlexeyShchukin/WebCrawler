# Content acceptance fixture

This opt-in stack uses disposable PostgreSQL, RabbitMQ, Redis, MinIO and Elasticsearch and the actual Frontier, Fetcher and Content images. It must not be combined with the repository's deployment Compose file or used with production data. Test credentials and object/index names are deliberately limited to this fixture; PostgreSQL uses `tmpfs`. The `index_identity` volume is project-scoped and must be removed after the run.

The fixture origin reuses Fetcher's isolated synthetic server. Its public-shaped address exists only on the internal `origin` network; Fetcher's normal SSRF checks remain enabled. The test-only gate server and `sitecustomize.py` are mounted only into this stack. Gates can pause Content after transaction A, before/after an Elasticsearch write, after transaction B, and before publication or after confirmation. A gate is inactive until explicitly armed for an event or page ID; no debug route is added to a production application.

The Content bootstrap job creates the test schema through revision 0002 and transfers ownership before the non-superuser migration job. The index initializer creates the disposable index and passes its UUID to the test-only Content launcher. No real deployment `.env`, index, database or credentials are used.

From `services/content-service`, when Docker is available:

```powershell
docker compose --project-name content-audit-e2e --env-file ../../.env.example -f tests/e2e/compose.yml build
docker compose --project-name content-audit-e2e --env-file ../../.env.example -f tests/e2e/compose.yml up -d --wait --wait-timeout 180
uv run python tests/e2e/run_checks.py
```

Only this named disposable project may be removed after recording the results:

```powershell
docker compose --project-name content-audit-e2e --env-file ../../.env.example -f tests/e2e/compose.yml down --volumes
```

The smoke test checks isolated endpoints and a gate; it does not claim S10.2 delivery or S10.3 recovery acceptance.
