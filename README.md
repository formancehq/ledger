<p align="center">
  <img src="https://formance01.b-cdn.net/Github-Attachements/banners/ledger-readme-banner.webp" alt="Formance Ledger" width="100%" />
</p>

# Formance Ledger

Formance Ledger is a programmable financial core ledger for money-moving applications. It records atomic transactions made of postings between accounts, and supports [Numscript](https://docs.formance.com/modules/numscript/introduction), a language for modeling financial transactions.

Use Ledger as a standalone service or as part of the [Formance Platform](https://www.formance.com/). It is designed for applications that need to track assets and ownership, such as:

- Apps that track user balances and ownership of funds held in FBO accounts
- Digital asset platforms and exchanges that represent funds in multiple denominations
- Payment systems that move funds from acquiring through payout
- Lending systems that track amounts due and amounts to be disbursed

## Try the Ledger API in a virtual sandbox

Explore the Ledger v3 API before running a node. Beeceptor uses the [Ledger OpenAPI specification](./openapi.yml) to create a virtual sandbox where you can test how your client handles a page of transactions.

<a href="https://beeceptor.com/openapi-mock-server/?url=https%3A%2F%2Fraw.githubusercontent.com%2Fformancehq%2Fledger%2Fmain%2Fopenapi.yml"><img src="https://cdn.beeceptor.com/assets/images/buttons/mock-openapi-with-beeceptor.png" alt="Launch virtual sandbox on Beeceptor" width="376" /></a>

Set `SANDBOX_URL` to the generated base URL and request a simulated transaction list:

```sh
curl "$SANDBOX_URL/v3/demo/transactions"
```

Use synthetic data only. Run a Ledger node to test posting rules, balances, and persistence.

## Run locally

To start a single Ledger v3 node, follow the [local deployment guide](./docs/ops/deployment.md#local-deployment).

For Kubernetes deployment, see the [operator deployment guide](./docs/ops/deployment.md#kubernetes-deployment-with-operator).

## Artifacts

Standalone binaries are available on the [releases page](https://github.com/formancehq/ledger/releases). Container images are available on [GitHub Container Registry](https://github.com/formancehq/ledger/pkgs/container/ledger).

## Documentation

The [Ledger documentation](https://docs.formance.com) covers the public API and usage. This repository also contains [operations](./docs/ops/), [development](./docs/technical/), and [product](./docs/sales/) documentation. See [docs/README.md](./docs/README.md) for the full index.

## Community

Ask questions and share what you build in [GitHub Discussions](https://github.com/orgs/formancehq/discussions).

## Contributing

See the [contributor guide](./docs/technical/contributing/getting-started.md).
