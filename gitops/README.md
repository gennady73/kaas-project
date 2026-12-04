# Argo CD source settings

Each file is the `spec.source` patch for one existing Argo CD Application in `openshift-gitops`. Today they point to `https://github.com/gennady73/kaas.git` at commit `328468f`.

To move an Application to this repository, set `repoURL` to `https://github.com/gennady73/kaas-project.git` and `targetRevision` to a reviewed full commit SHA. Then sync by hand. Keep auto-sync and prune off.
