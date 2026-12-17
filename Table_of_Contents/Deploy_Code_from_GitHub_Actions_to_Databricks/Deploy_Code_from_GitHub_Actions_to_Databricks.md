# Step-by-Step Guide: Deploy Code from GitHub Actions to Databricks

## 1. Overview

This guide explains how to deploy code from a GitHub repository to Databricks using:

- GitHub Actions
- Databricks CLI
- Databricks Asset Bundles (DABs)
- GitHub OIDC authentication
- CI/CD pipelines

The deployment process supports three environments:

- Development (DEV)
- Quality Assurance (QA)
- Production (PROD)

---

## 2. Deployment Architecture

<img src="Deploy_Code_from_GitHub_Actions_to_Databricks_media/media/image1.png" style="width:6.5in;height:5.0in" />

---

## 3. Prerequisites

Before configuring the deployment pipeline, ensure the following requirements are met:

1. A GitHub repository containing Databricks notebooks or Python code.
2. Access to the target Databricks workspace.
3. A Databricks service principal with the necessary permissions.
4. Permission to configure GitHub Actions workflows.
5. Permission to configure GitHub environments, variables, and secrets.
6. A Databricks Asset Bundle configuration file.
7. GitHub OIDC federation configured for secure authentication.

### Environment Configuration

| Environment | Git Branch | Databricks Target |
|-------------|------------|-------------------|
| Development | `develop` | `dev` |
| QA | `release` | `qa` |
| Production | `main` | `prod` |

**Note:** The branch names and environment mappings are examples and can be adjusted based on organizational requirements.

---

## 4. Create the GitHub Repository Structure

Organize the GitHub repository using the following structure:

<img src="Deploy_Code_from_GitHub_Actions_to_Databricks_media/media/image2.png" style="width:7.0in;height:6.0in" />


### File Descriptions

| File | Description |
|------|-------------|
| `.github/workflows/deploy.yml` | GitHub Actions CI/CD workflow |
| `databricks.yml` | Databricks Asset Bundle configuration |
| `resources/jobs.yml` | Databricks job definitions |
| `src/process_data.py` | Python code deployed to Databricks |
| `tests/test_process_data.py` | Unit tests |
| `requirements.txt` | Python dependencies |

---

## 5. Configure Databricks Asset Bundles

Create a file named `databricks.yml` in the root directory.

### File: `databricks.yml`

```yaml
bundle:
  name: data_pipeline

include:
  - resources/*.yml

targets:
  dev:
    mode: development
    default: true
    workspace:
      host: https://dev-workspace.cloud.databricks.com

  qa:
    mode: production
    workspace:
      host: https://qa-workspace.cloud.databricks.com
      root_path: /Workspace/Shared/.bundles/${bundle.name}/${bundle.target}

  prod:
    mode: production
    workspace:
      host: https://prod-workspace.cloud.databricks.com
      root_path: /Workspace/Shared/.bundles/${bundle.name}/${bundle.target}
```

### Explanation

- `bundle.name`: Defines the name of the Databricks Asset Bundle.
- `include`: Specifies additional resource configuration files.
- `targets`: Defines deployment environments.
- `mode`: Specifies development or production deployment behavior.
- `workspace.host`: Identifies the target Databricks workspace.
- `workspace.root_path`: Specifies where bundle deployment files are stored.

**Important:** Replace the example workspace URLs with your organization's Databricks workspace URLs.

The deployment service principal must have appropriate permissions for the configured workspace paths.

---

## 6. Define a Databricks Job

Create the file `resources/jobs.yml`.

### File: `resources/jobs.yml`

```yaml
resources:
  jobs:
    data_processing_job:
      name: data-processing-${bundle.target}

      tasks:
        - task_key: process_data

          spark_python_task:
            python_file: ../src/process_data.py

          new_cluster:
            spark_version: 15.4.x-scala2.12
            node_type_id: i3.xlarge
            num_workers: 1
```

### Explanation

The configuration defines a Databricks job with the following properties:

| Property | Description |
|----------|-------------|
| `data_processing_job` | Logical job resource identifier |
| `name` | Databricks job name |
| `task_key` | Unique task identifier |
| `spark_python_task` | Executes a Python script |
| `python_file` | Path to the Python script |
| `new_cluster` | Defines job compute |
| `spark_version` | Databricks Runtime version |
| `node_type_id` | Compute instance type |
| `num_workers` | Number of worker nodes |

**Note:** The compute configuration is an AWS example. Adjust it to match the target cloud provider, supported runtime versions, cluster policies, and available instance types.

---

## 7. Create the Python Application

Create the file `src/process_data.py`.

### File: `src/process_data.py`

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

data = [
    (1, "Alice"),
    (2, "Bob"),
    (3, "Charlie")
]

df = spark.createDataFrame(
    data,
    ["id", "name"]
)

df.show()
```

### Explanation

The Python script:

1. Initializes a Spark session.
2. Creates sample data.
3. Converts the data into a Spark DataFrame.
4. Displays the DataFrame results.

This script will be deployed as part of the Databricks Asset Bundle.

---

## 8. Configure GitHub Authentication to Databricks

GitHub Actions must authenticate to Databricks before deploying code.

The recommended authentication method is **OpenID Connect (OIDC) federation**.

OIDC allows GitHub Actions to authenticate without storing long-lived Databricks personal access tokens.

### Step 1: Create a Databricks Service Principal

In Databricks:

1. Open the Databricks account console.
2. Navigate to user and identity management.
3. Create or select a service principal.
4. Grant the service principal access to the target workspace.
5. Assign the required permissions to deploy and manage Databricks resources.

### Step 2: Configure Federation

Configure a federation policy for the Databricks service principal.

The policy must trust the appropriate GitHub Actions identity, including the intended repository and deployment environment.

### Step 3: Configure GitHub Environments

In GitHub:

1. Open the repository.
2. Select **Settings**.
3. Select **Environments**.
4. Create the following environments:
   - `dev`
   - `qa`
   - `prod`

### Step 4: Configure Environment Variables

Add the following variables to each GitHub environment.

| Variable | Description |
|----------|-------------|
| `DATABRICKS_HOST` | Target Databricks workspace URL |
| `DATABRICKS_CLIENT_ID` | Databricks service principal application ID |

Example:

```text
DATABRICKS_HOST=https://dev-workspace.cloud.databricks.com

DATABRICKS_CLIENT_ID=<service-principal-application-id>
```

Configure the corresponding values separately for DEV, QA, and PROD.

For production, configure required reviewers in GitHub environment protection settings when supported.

---

## 9. Create the GitHub Actions Workflow

Create the file `.github/workflows/deploy.yml`.

### File: `.github/workflows/deploy.yml`

```yaml
name: Deploy to Databricks

on:
  push:
    branches:
      - develop
      - release
      - main

  workflow_dispatch:

permissions:
  id-token: write
  contents: read

jobs:
  deploy:
    runs-on: ubuntu-latest

    environment: >-
      ${{
        github.ref_name == 'main' && 'prod' ||
        github.ref_name == 'release' && 'qa' ||
        'dev'
      }}

    env:
      DATABRICKS_AUTH_TYPE: github-oidc
      DATABRICKS_HOST: ${{ vars.DATABRICKS_HOST }}
      DATABRICKS_CLIENT_ID: ${{ vars.DATABRICKS_CLIENT_ID }}

    steps:
      - name: Checkout Repository
        uses: actions/checkout@v4

      - name: Install Databricks CLI
        uses: databricks/setup-cli@main

      - name: Determine Deployment Target
        id: target
        shell: bash
        run: |
          case "$GITHUB_REF_NAME" in
            main)
              echo "target=prod" >> "$GITHUB_OUTPUT"
              ;;
            release)
              echo "target=qa" >> "$GITHUB_OUTPUT"
              ;;
            develop)
              echo "target=dev" >> "$GITHUB_OUTPUT"
              ;;
            *)
              exit 1
              ;;
          esac

      - name: Validate Databricks Bundle
        run: |
          databricks bundle validate \
            --target "${{ steps.target.outputs.target }}"

      - name: Deploy Databricks Bundle
        run: |
          databricks bundle deploy \
            --target "${{ steps.target.outputs.target }}"

      - name: Verify Deployment
        run: |
          databricks bundle summary \
            --target "${{ steps.target.outputs.target }}"
```

### Workflow Explanation

| Step | Description |
|------|-------------|
| Checkout Repository | Downloads the GitHub repository onto the runner |
| Install Databricks CLI | Installs the Databricks command-line interface |
| Determine Deployment Target | Selects DEV, QA, or PROD based on the Git branch |
| Validate Databricks Bundle | Validates the bundle configuration |
| Deploy Databricks Bundle | Deploys code and resources to Databricks |
| Verify Deployment | Displays deployed bundle resource information |

### Deployment Triggers

| GitHub Event | Branch | Target |
|--------------|--------|--------|
| Push | `develop` | DEV |
| Push | `release` | QA |
| Push | `main` | PROD |

**Security Recommendation:** For production pipelines, pin third-party GitHub Actions to reviewed commit SHAs, restrict deployment permissions, and require appropriate approvals before production deployment.

---

## 10. Commit and Push Code to GitHub

After creating the configuration files, commit the changes to GitHub.

### Step 1: Switch to the Development Branch

```bash
git checkout develop
```

### Step 2: Stage Changes

```bash
git add .
```

### Step 3: Commit Changes

```bash
git commit -m "Configure Databricks CI/CD deployment"
```

### Step 4: Push Changes

```bash
git push origin develop
```

### Expected Result

When the changes are pushed to the `develop` branch:

1. GitHub detects the push event.
2. GitHub Actions starts the deployment workflow.
3. The workflow checks out the repository.
4. The Databricks CLI is installed.
5. GitHub Actions authenticates to Databricks.
6. The Databricks Asset Bundle is validated.
7. The bundle is deployed to the DEV workspace.
8. The workflow displays the deployment summary.

---

## 11. Monitor GitHub Actions Deployment

To monitor the deployment:

1. Open the GitHub repository.
2. Select the **Actions** tab.
3. Select **Deploy to Databricks**.
4. Open the latest workflow run.
5. Review the status of each deployment step.

### Example Successful Deployment

<img src="Deploy_Code_from_GitHub_Actions_to_Databricks_media/media/image3.png" style="width:9.0in;height:6.0in" />

If a step fails, review its GitHub Actions logs to identify the error.

---

## 12. Verify Deployment in Databricks

After GitHub Actions completes successfully:

1. Log in to the target Databricks workspace.
2. Navigate to **Workflows**.
3. Select **Jobs & Pipelines**.
4. Locate the deployed job.
5. Verify the job configuration.
6. Verify the Python script or notebook reference.
7. Run the job in a test environment.
8. Review the execution results.

### Expected Job Names

| Environment | Job Name |
|-------------|----------|
| DEV | `data-processing-dev` |
| QA | `data-processing-qa` |
| PROD | `data-processing-prod` |

**Note:** Deploying a Databricks Asset Bundle does not automatically execute its jobs.

---

## 13. Execute the Databricks Job

To execute the deployed job, use the Databricks CLI.

### Execute in DEV

```bash
databricks bundle run data_processing_job --target dev
```

### Execute in QA

```bash
databricks bundle run data_processing_job --target qa
```

### Execute in PROD

```bash
databricks bundle run data_processing_job --target prod
```

The command starts the specified job in the selected environment.

Production job execution should follow the organization's approval and operational procedures.

---

## 14. Recommended Enterprise CI/CD Deployment Process

For enterprise deployments, implement a controlled promotion process across DEV, QA, and PROD.

### Development Deployment

```text
Developer
    |
    v
Feature Branch
    |
    v
Pull Request
    |
    v
Code Review
    |
    v
Merge into develop
    |
    v
GitHub Actions
    |
    v
Deploy to DEV
```

### QA Deployment

```text
DEV Validation Completed
    |
    v
Merge into release
    |
    v
GitHub Actions
    |
    v
Deploy to QA
    |
    v
QA Testing
    |
    v
QA Approval
```

### Production Deployment

```text
QA Approval
    |
    v
Merge into main
    |
    v
GitHub Actions
    |
    v
Production Approval Gate
    |
    v
Deploy to PROD
    |
    v
Verify Deployment
    |
    v
Production Validation
```

### Deployment Control Matrix

| Stage | Git Branch | Deployment | Approval |
|-------|------------|------------|----------|
| Development | `develop` | Automatic | Code review recommended |
| QA | `release` | Automatic | QA validation |
| Production | `main` | Controlled | Production approval |
| Post-Deployment | `main` | Verification | Operational validation |

---

## 15. Troubleshooting Common Deployment Issues

### Issue 1: Authentication Failure

**Example Error:**

```text
Error: authentication failed
```

**Possible Causes:**

- Incorrect Databricks workspace URL.
- Incorrect service principal application ID.
- Missing or incorrect OIDC federation policy.
- Missing GitHub `id-token: write` permission.
- Service principal lacks required permissions.

**Resolution:**

Verify GitHub environment variables, the Databricks federation policy, and service principal permissions.

### Issue 2: Bundle Validation Failure

**Example Error:**

```text
Error: bundle validation failed
```

**Possible Causes:**

- Invalid YAML syntax.
- Incorrect resource configuration.
- Missing files.
- Unsupported resource properties.

**Resolution:**

Execute:

```bash
databricks bundle validate --target dev
```

Review and correct the reported configuration errors.

### Issue 3: Deployment Permission Denied

**Example Error:**

```text
Error: permission denied
```

**Possible Causes:**

- Insufficient workspace permissions.
- Missing job management permissions.
- Missing permissions on the bundle deployment path.

**Resolution:**

Verify that the deployment service principal has the required permissions in the target Databricks workspace.

### Issue 4: Databricks Job Fails After Deployment

**Possible Causes:**

- Incorrect Python script path.
- Unsupported Databricks Runtime.
- Invalid compute configuration.
- Missing Python dependencies.
- Insufficient data access permissions.

**Resolution:**

Open the Databricks job run logs and review the error details.

---

## 16. CI/CD Best Practices

For production-ready deployments:

1. **Use OIDC authentication:** Avoid long-lived personal access tokens.
2. **Use service principals:** Separate automated deployment identities from individual user accounts.
3. **Separate environments:** Maintain independent DEV, QA, and PROD configurations.
4. **Validate before deployment:** Run bundle validation and automated tests before deploying.
5. **Use pull requests:** Require code review before merging changes.
6. **Protect production:** Configure GitHub environment approvals and branch protection.
7. **Apply least privilege:** Grant only the Databricks permissions required for deployment.
8. **Pin GitHub Actions:** Use reviewed immutable action versions where practical.
9. **Monitor deployments:** Review GitHub Actions logs and Databricks job runs.
10. **Plan rollback procedures:** Maintain a documented process for redeploying a previously validated version.

---

## 17. Summary

The complete deployment process is:

```text
Step 1: Create GitHub Repository
            |
            v
Step 2: Add Databricks Code
            |
            v
Step 3: Create databricks.yml
            |
            v
Step 4: Define Databricks Jobs
            |
            v
Step 5: Configure Service Principal
            |
            v
Step 6: Configure GitHub OIDC
            |
            v
Step 7: Configure GitHub Environments
            |
            v
Step 8: Create GitHub Actions Workflow
            |
            v
Step 9: Commit and Push Code
            |
            v
Step 10: GitHub Actions Starts
            |
            v
Step 11: Validate Databricks Bundle
            |
            v
Step 12: Deploy to Databricks
            |
            v
Step 13: Verify Deployment
            |
            v
Step 14: Execute and Test Job
            |
            v
Deployment Complete
```

## 18. References

- [Databricks GitHub Actions Documentation](https://docs.databricks.com/aws/en/dev-tools/ci-cd/github)
- [Databricks GitHub OIDC Authentication](https://docs.databricks.com/aws/en/dev-tools/auth/provider-github)
- [Databricks Asset Bundles Documentation](https://docs.databricks.com/aws/en/dev-tools/bundles/)
- [GitHub Actions Documentation](https://docs.github.com/en/actions)

---

**Conclusion:** GitHub Actions and Databricks Asset Bundles provide a repeatable CI/CD deployment process for Databricks notebooks, Python scripts, and jobs. By combining automated validation, OIDC authentication, environment-specific configuration, and controlled production approvals, teams can deploy Databricks applications consistently across DEV, QA, and PROD.

# [README](./../../README.md)
