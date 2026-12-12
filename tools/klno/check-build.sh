#!/bin/bash
# Runs only inside the local Linux builder, on an archive of one committed tree.
set -euo pipefail
test "$(go env GOVERSION)" = "go$(awk '/^go / {print $2; exit}' backend/go.mod)"
test "$(cat backend/cmd/server/VERSION)" = "$VERSION"
docker info >/dev/null
docker compose version
for test in deploy/tests/docker-compose-{security,gateway-env,simple-mode-env}-test.sh \
            deploy/tests/docker-runtime-resources-test.sh deploy/test-caddyfile-cache.sh; do
    sh "$test"
done
bash -n deploy/apple-container.sh
# Apple container lifecycle tests require native macOS plutil/stat.
echo "Linux target: macOS lifecycle test not run"
python3 tools/test_backend_unit_runner_test.py
python3 -m unittest discover -s .github/release-tools -p 'test_release_matrix.py'
bash -n .github/release-tools/release-images.sh
python3 -m unittest discover -s tools/klno
pnpm --dir frontend install --frozen-lockfile
make test-frontend
pnpm --dir frontend audit --prod --audit-level=high --json >/tmp/audit.json || {
    code=$?
    test "$code" = 1
}
python3 - <<'PY'
import json
with open("/tmp/audit.json") as report:
    audit = json.load(report)
if "error" in audit or not any(isinstance(audit.get(key), dict) for key in ("advisories", "vulnerabilities")):
    raise SystemExit("incomplete pnpm audit; cannot verify exceptions")
PY
python3 tools/check_pnpm_audit_exceptions.py --audit /tmp/audit.json --exceptions .github/audit-exceptions.yml
(
    cd backend
    golangci-lint run --timeout=30m
    govulncheck ./...
    make test-unit
    go test -count=1 -tags=integration ./...
    go test -race -tags=unit -timeout=60s -run '^Test(Recorder|OpenAIRecording)' ./internal/pkg/upstreamrecord ./internal/service
)
pnpm --dir frontend run build
test -s backend/internal/web/dist/index.html
(
    cd backend
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -mod=readonly -trimpath -tags=embed \
      -ldflags="-s -w -X main.Commit=$COMMIT -X main.Date=$BUILD_DATE -X main.BuildType=release" \
      -o /tmp/sub2api ./cmd/server
)
/tmp/sub2api --version 2>&1 | grep -F "Sub2API $VERSION (commit: $COMMIT,"
cp /tmp/sub2api /out/sub2api
tar -czf "/out/sub2api_${VERSION}_linux_amd64.tar.gz" LICENSE README*.md deploy -C /tmp sub2api
