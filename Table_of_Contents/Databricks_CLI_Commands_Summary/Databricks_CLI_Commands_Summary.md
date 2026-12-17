# Databricks CLI Commands Summary

A practical command reference for Databricks CLI and GitHub Actions CI/CD deployments.

> Examples assume the modern Databricks CLI (v0.205+), a configured workspace identity, and a Databricks Asset Bundle with `dev`, `qa`, and `prod` targets. Replace placeholders with your actual values. Some commands require workspace permissions.

## 1. CLI and authentication

| Command | Purpose |
|---|---|
| `databricks version` | Show installed CLI version. |
| `databricks auth login --host https://<workspace-host>` | Log in interactively (local development). |
| `databricks auth profiles` | List authentication profiles. |
| `databricks auth describe` | Inspect the resolved authentication method. |
| `databricks auth describe --profile DEV` | Inspect a named profile. |
| `databricks --help` | Show top-level command help. |
| `databricks bundle --help` | Show bundle subcommands. |

For GitHub Actions, prefer OIDC federation and environment-specific service principals rather than personal access tokens.

```yaml
permissions:
  id-token: write
  contents: read

env:
  DATABRICKS_AUTH_TYPE: github-oidc
  DATABRICKS_HOST: ${{ vars.DATABRICKS_HOST }}
  DATABRICKS_CLIENT_ID: ${{ vars.DATABRICKS_CLIENT_ID }}
```

GitHub OIDC federation must also be configured and authorized in Databricks.

## 2. Databricks Asset Bundle commands

| Command | Purpose |
|---|---|
| `databricks bundle init` | Initialize a bundle from a template. |
| `databricks bundle validate --target dev` | Validate the DEV bundle. |
| `databricks bundle validate --target qa` | Validate the QA bundle. |
| `databricks bundle validate --target prod` | Validate the PROD bundle. |
| `databricks bundle deploy --target dev` | Deploy bundle resources to DEV. |
| `databricks bundle deploy --target qa` | Deploy bundle resources to QA. |
| `databricks bundle deploy --target prod` | Deploy bundle resources to PROD. |
| `databricks bundle summary --target dev` | Display DEV deployment resource information. |
| `databricks bundle run data_processing_job --target dev` | Execute a deployed bundle job. |
| `databricks bundle destroy --target dev` | Delete resources managed by the DEV bundle; use with caution. |

**Deployment sequence:**

```bash
databricks bundle validate --target dev
databricks bundle deploy --target dev
databricks bundle summary --target dev
# Optional execution after deployment:
databricks bundle run data_processing_job --target dev
```

**Production sequence (after approvals):**

```bash
databricks bundle validate --target prod
databricks bundle deploy --target prod
databricks bundle summary --target prod
```

Deployment updates resources but does **not** automatically run a job. The `bundle run` command executes the specified resource.

## 3. Databricks Jobs commands

| Command | Purpose |
|---|---|
| `databricks jobs list` | List jobs. |
| `databricks jobs get <job-id>` | Retrieve job configuration. |
| `databricks jobs run-now <job-id>` | Trigger a job run. |
| `databricks jobs list-runs --job-id <job-id>` | List runs for a job. |
| `databricks jobs get-run <run-id>` | Retrieve a run's status and metadata. |
| `databricks jobs cancel-run <run-id>` | Cancel a running job. |

```bash
databricks jobs list
databricks jobs get 123456
databricks jobs run-now 123456
databricks jobs list-runs --job-id 123456
databricks jobs get-run 789012
```

## 4. Workspace commands

| Command | Purpose |
|---|---|
| `databricks workspace list /Workspace/Shared` | List objects in a workspace folder. |
| `databricks workspace mkdirs /Workspace/Shared/my-project` | Create workspace directories. |
| `databricks workspace import-dir ./notebooks /Workspace/Shared/my-project` | Import a local notebook directory. |
| `databricks workspace export-dir /Workspace/Shared/my-project ./exported` | Export workspace directory contents. |
| `databricks workspace delete /Workspace/Shared/my-project --recursive` | Recursively delete a workspace directory; use with caution. |

When using Asset Bundles, prefer `bundle deploy` for bundle-managed workspace files instead of manually importing them.

## 5. Compute and DBFS commands

| Command | Purpose |
|---|---|
| `databricks clusters list` | List clusters. |
| `databricks clusters get <cluster-id>` | Get cluster details. |
| `databricks clusters start <cluster-id>` | Start a cluster. |
| `databricks clusters delete <cluster-id>` | Terminate a cluster (API calls this delete). |
| `databricks fs ls dbfs:/` | List DBFS root. |
| `databricks fs cp ./sample.csv dbfs:/tmp/sample.csv` | Upload a file to DBFS. |
| `databricks fs cp dbfs:/tmp/sample.csv ./sample.csv` | Download a file from DBFS. |

For new data workflows, prefer Unity Catalog volumes over DBFS root where supported and appropriate.

## 6. GitHub Actions deployment workflow

Example `.github/workflows/deploy.yml`:

```yaml
name: Deploy to Databricks

on:
  push:
    branches: [develop, release, main]
  workflow_dispatch:

permissions:
  contents: read
  id-token: write

jobs:
  deploy:
    runs-on: ubuntu-latest
    environment: ${{ github.ref_name == 'main' && 'prod' || github.ref_name == 'release' && 'qa' || 'dev' }}
    env:
      DATABRICKS_AUTH_TYPE: github-oidc
      DATABRICKS_HOST: ${{ vars.DATABRICKS_HOST }}
      DATABRICKS_CLIENT_ID: ${{ vars.DATABRICKS_CLIENT_ID }}
    steps:
      - name: Checkout
        uses: actions/checkout@v4
      - name: Install Databricks CLI
        uses: databricks/setup-cli@main
      - name: Select target
        id: target
        shell: bash
        run: |
          case "$GITHUB_REF_NAME" in
            develop) echo "value=dev" >> "$GITHUB_OUTPUT" ;;
            release) echo "value=qa" >> "$GITHUB_OUTPUT" ;;
            main) echo "value=prod" >> "$GITHUB_OUTPUT" ;;
            *) exit 1 ;;
          esac
      - name: Validate
        run: databricks bundle validate --target "${{ steps.target.outputs.value }}"
      - name: Deploy
        run: databricks bundle deploy --target "${{ steps.target.outputs.value }}"
      - name: Verify
        run: databricks bundle summary --target "${{ steps.target.outputs.value }}"
```

Configure GitHub environments named `dev`, `qa`, and `prod`, each with the correct `DATABRICKS_HOST` and `DATABRICKS_CLIENT_ID`. Protect the `prod` environment with required reviewers where available. Pin GitHub Actions to reviewed commit SHAs for hardened production use.

## 7. Deployment verification checklist

- [ ] CLI installed and correct version verified.
- [ ] GitHub OIDC identity configured and authorized in Databricks.
- [ ] Target workspace and service principal match the intended environment.
- [ ] Bundle validation passes.
- [ ] Deployment command completes successfully.
- [ ] Bundle summary shows expected resources.
- [ ] Databricks job configuration is correct.
- [ ] Optional test job run completes successfully.
- [ ] Production approvals and rollback procedure are documented.

## 8. Official documentation

- [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/)
- [Databricks Asset Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
- [Databricks GitHub Actions](https://docs.databricks.com/aws/en/dev-tools/ci-cd/github)
- [GitHub OIDC authentication](https://docs.databricks.com/aws/en/dev-tools/auth/provider-github)

*Note: Examples are illustrative. Confirm command options and cloud-specific requirements against the CLI version installed in your environment.*

## References
* [Databricks CLI (Command Line Interface) - How to Install & Use | Databricks Tutorial - SleekData - YouTube](https://www.youtube.com/watch?v=Jqn4LBNQ1_U)

# [README](./../../README.md)