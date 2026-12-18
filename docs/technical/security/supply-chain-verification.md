# Supply chain verification

Tagged releases publish signed SBOMs and OCI images. This page explains how to
verify them.

## Prerequisites

Install [cosign](https://docs.sigstore.dev/cosign/system_config/installation/)
and [Docker](https://docs.docker.com/get-docker/) with BuildKit support.

## Verify an OCI image signature

```bash
cosign verify ghcr.io/formancehq/ledger:v3.0.0 \
  --certificate-identity-regexp='https://github.com/formancehq/ledger/.*' \
  --certificate-oidc-issuer='https://token.actions.githubusercontent.com'
```

Replace `ledger` with `ledger-operator` to verify the operator image.

## Inspect an image SBOM

BuildKit attaches an SPDX SBOM to each platform of each image. Inspect it by
digest:

```bash
docker buildx imagetools inspect ghcr.io/formancehq/ledger@sha256:<digest> \
  --format '{{json .SBOM}}'
```

The SBOM lists Go dependencies and OS packages from the base image.

## Verify an archive SBOM signature

Each release archive has an `.spdx.json` sidecar and a `.cdx.json`
(CycloneDX) sidecar. Both are signed with cosign keyless signing:

```bash
cosign verify-blob \
  --bundle ledger_v3.0.0_linux-amd64.tar.gz.spdx.json.bundle \
  --certificate-identity-regexp='https://github.com/formancehq/ledger/.*' \
  --certificate-oidc-issuer='https://token.actions.githubusercontent.com' \
  ledger_v3.0.0_linux-amd64.tar.gz.spdx.json
```

## Scan for vulnerabilities

Use [Grype](https://github.com/anchore/grype) against the SBOM to check for
known CVEs without pulling the full image:

```bash
grype sbom:ledger_v3.0.0_linux-amd64.tar.gz.spdx.json
```

## OIDC identity

All Formance release artifacts are signed from GitHub Actions with:

| Field | Value |
|---|---|
| OIDC issuer | `https://token.actions.githubusercontent.com` |
| Certificate identity | `https://github.com/formancehq/ledger/.github/workflows/release.yml@refs/tags/v*` |

## SBOM formats

| Format | Extension | Standard |
|---|---|---|
| SPDX 2.3 JSON | `.spdx.json` | ISO/IEC 5962:2021 |
| CycloneDX 1.5 JSON | `.cdx.json` | OWASP |
