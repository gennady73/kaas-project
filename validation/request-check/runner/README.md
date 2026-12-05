# Request check on GitHub: in-cluster runner

The request check runs inside the cluster on a self-hosted GitHub Actions runner managed by
[Actions Runner Controller](https://docs.github.com/actions/hosting-your-own-runners/managing-self-hosted-runners-with-actions-runner-controller) (ARC).
The verdict is posted on the tenant's pull request as the commit status `kaas/request-check`.

## How it works

1. A tenant opens a PR that adds or changes one file, `tenants/<name>/request.yaml`.
2. **Request gate** (`.github/workflows/request-gate.yml`, GitHub-hosted runner) marks the PR `kaas/request-check: pending`.
   A PR without a request file gets `success` at once, so it isn't blocked.
3. **Request check** is started by the gate when the PR comes from a branch of this repository. For a PR from a fork it does not start: the owner reviews the request and opens **Actions > Request check > Run workflow** with the PR number. The same button runs a check again.
4. **Request check** (`.github/workflows/request-check.yml`) runs on the in-cluster runner:
   - checks out `main`, never the PR;
   - reads the request file from the PR head commit through the API (`gh_check.py resolve`). It refuses a PR that is closed or that changes any other file;
   - runs `run_check.py`, as in the [request check README](../README.md);
   - posts the verdict on the PR head commit: `success` for APPROVE, `failure` for REJECT or INCONCLUSIVE, `error` when the run failed;
   - keeps the evidence folder as a workflow artifact for 30 days.
5. With `kaas/request-check` required on `main`, the PR can merge only after APPROVE. A new commit on the PR resets the status to pending.

## Why it's built this way

`kaas-project` is public. GitHub [warns](https://docs.github.com/actions/hosting-your-own-runners/managing-self-hosted-runners/about-self-hosted-runners#self-hosted-runner-security)
against self-hosted runners on public repositories, because a workflow from a PR could run on them. So:

| Risk | Guard |
|---|---|
| A PR runs its own code on the runner | The only workflow that targets the runner is `workflow_dispatch`. It is started by hand, or by the Request gate for a PR from a branch of this repository. Both need write access to the repository. Either way it runs the workflow and code from `main` and treats the request file as data. `pull_request_target` is not used: GitHub blocks it by default on public repositories since 2 December 2026. |
| A request loads the cluster without review | A check that starts by itself has not been read by the owner first. The limits in `checks.json` bound what any request can ask for, and are checked before anything touches the cluster. |
| A PR edits the workflow | Changes to `.github/` take effect only after merge to `main`. A PR that touches anything besides its request file is refused. |
| A PR from a fork | The check never starts by itself for a fork: the gate compares the PR's head repository with this one, and its token is read-only for forks, so it cannot start a workflow. Fork workflows need approval (setting below). |
| The gate can start workflows | The gate has `actions: write` so it can start the check. It runs on a GitHub-hosted runner, checks out nothing, and passes only the PR number. |
| The runner's cluster access | Service account `kaas-request-check` in `rbac.yaml`: Jobs, ConfigMaps, and Secrets it creates and deletes but cannot read in `kaas-demo`; in `kaas-kafka` only read access to the smoke account, its topics, the CA and broker pods, plus `patch` on the `kaas-smoke-client` quota. No cluster-wide rights. |
| Two checks at once | `maxRunners: 1` and a workflow concurrency group. Every run shares the smoke account's quota. |
| Runner privileges | No Docker-in-Docker, no privileged pod. UID 1001 under the `nonroot-v2` SCC. A fresh pod per job, deleted after it. |
| The GitHub token | Fine-grained, `kaas-project` only, typed into `oc` by the owner, never written into the repository or chat. |

## What to set up

### Once, on GitHub

0. **Workflows.** They live in `.github/workflows/`. Claude's GitHub access can't write there, so the owner pushes any change to them.
1. **Token for ARC.** Personal accounts can't use a GitHub App with ARC; GitHub's docs require an app owned by an organization.
   Create a fine-grained token at **Settings > Developer settings > Fine-grained tokens > Generate new token**:
   - Resource owner `gennady73`, Repository access **Only select repositories** > `kaas-project`.
   - Repository permissions: **Administration: Read and write**. Metadata: Read-only is added by itself. Nothing else.
   - Expiration: your choice. When it expires, the runner stops picking up jobs. Replace the Secret (below) to renew it.
2. **Fork PRs.** Settings > Actions > General > *Approval for running fork pull request workflows*: **Require approval for all external contributors**.
3. **Default token.** Same page, *Workflow permissions*: **Read repository contents and packages permissions**. The workflows ask for what they need.
4. **Runner image.** After this PR merges, run **Actions > Runner image > Run workflow** once. It publishes
   `ghcr.io/gennady73/kaas-request-runner:2.338.2-1`. Then open the package (your profile > Packages > `kaas-request-runner` > Package settings)
   and set **Change visibility > Public**, so the cluster can pull it without a pull secret. It holds no secrets.
5. **Required status** (after the first check has run, so GitHub knows the name):
   Settings > Rules > Rulesets > New branch ruleset. The ruleset in use, `topic-request-check`:

   | Setting | Value | Why |
   |---|---|---|
   | Enforcement status | Active | |
   | Bypass list | `gennady73`, Always allow | The owner can merge while the runner is down. GitHub then offers a "merge without waiting" option on a request PR, so use it only for that. |
   | Target branches | Default (`main`) | |
   | Restrict deletions | On | |
   | Require status checks to pass | On, check `kaas/request-check`, source **GitHub Actions** | Both workflows post the status with the Actions token. Pinning the source means a status posted any other way doesn't count. |
   | Require branches to be up to date | Off | The check reads only the request file, so a newer `main` doesn't change its result. |
   | Block force pushes | On | |
   | Require a pull request before merging | Off | Not needed yet. A direct push to `main` by anyone outside the bypass list still needs the check. |

### Once, on the cluster (platform owner, logged in with `oc`)

```sh
cd kaas-project/validation/request-check/runner
CHARTS=oci://ghcr.io/actions/actions-runner-controller-charts

# 1. Controller, in arc-systems
helm install arc --namespace arc-systems --create-namespace --version 0.15.0 \
  -f controller-values.yaml $CHARTS/gha-runner-scale-set-controller

# 2. Namespace arc-runners, the runner's service account and its rights
oc apply -f rbac.yaml

# 3. The token. Typed at the prompt, so it stays out of shell history and this repository.
read -rs -p 'GitHub token: ' TOKEN; echo
printf %s "$TOKEN" | oc create secret generic kaas-arc-github -n arc-runners --from-file=github_token=/dev/stdin
unset TOKEN

# 4. Runner scale set. The release name is the runs-on label in request-check.yml.
helm install kaas-request-check --namespace arc-runners --version 0.15.0 \
  -f scale-set-values.yaml $CHARTS/gha-runner-scale-set
```

On Windows (PowerShell), steps 1, 2 and 4 are the same commands on one line each. Step 3 has no `/dev/stdin`, so the token goes in as an argument, visible to other local processes only while `oc` runs, and still never in the command history:

```powershell
$s = Read-Host 'GitHub token' -AsSecureString
$t = [Net.NetworkCredential]::new('', $s).Password
oc create secret generic kaas-arc-github -n arc-runners --from-literal=github_token=$t
Remove-Variable s, t
```

`oc apply -f rbac.yaml` on a namespace made earlier with `oc create` warns about a missing `last-applied-configuration` annotation. It's harmless; `oc` adds the annotation.

Check:

```sh
oc get pods -n arc-systems     # arc-gha-rs-controller-... and kaas-request-check-...-listener, both Running
oc get autoscalingrunnerset -n arc-runners
```

On GitHub, Settings > Actions > Runners shows the scale set `kaas-request-check`. No runner pod exists until a check starts.

Renew the token: `oc delete secret kaas-arc-github -n arc-runners`, then step 3 again.

Remove everything:

```sh
helm uninstall kaas-request-check -n arc-runners
helm uninstall arc -n arc-systems
oc delete -f rbac.yaml
```

## Installed

| Where | What |
|---|---|
| GitHub Packages | Runner image `ghcr.io/gennady73/kaas-request-runner:2.338.2-1`, built by the Runner image workflow, public |
| `arc-runners` | Secret `kaas-arc-github` (fine-grained token, `kaas-project` only) |
| `arc-systems`, `arc-runners` | `rbac.yaml` applied; Helm releases `arc` and `kaas-request-check`, chart 0.15.0 |
| `main` | Ruleset `topic-request-check` active |
| First check | Test PR 12 (tenant c sample request): run `pr12-47493480820-1`, 2 min 51 s, **APPROVE**, all 7 checks PASS, status posted on the PR. PR closed unmerged. |

## Run a check

Actions > **Request check** > Run workflow > PR number > Run. The run summary shows the verdict; the PR shows the status.
Exit codes and verdicts are the same as for `run_check.py`. The job fails unless the verdict is APPROVE.

## Files

| File | Role |
|---|---|
| `Dockerfile` | Runner image: `ghcr.io/actions/actions-runner` plus `oc`, `python3`, PyYAML. Set `OC_CHANNEL` to the cluster's minor version (for example `stable-4.18`). |
| `controller-values.yaml` | ARC controller values, watching only `arc-runners` |
| `scale-set-values.yaml` | Runner scale set values: repository, token Secret, one runner at most, service account, security context |
| `rbac.yaml` | Namespace `arc-runners`, service account `kaas-request-check` and its Roles |
| `gh_check.py` | Reads the request file of a PR; posts the verdict as a commit status |
| `../../../.github/workflows/request-check.yml` | The check, started by the owner |
| `../../../.github/workflows/request-gate.yml` | Marks each PR pending or passed |
| `../../../.github/workflows/runner-image.yml` | Builds the runner image on a GitHub-hosted runner |
