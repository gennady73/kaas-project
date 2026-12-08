# Keycloak realm (sandbox)

`realm-import.yaml` is the `KeycloakRealmImport` for realm `kaas-c5-poc`, which Apicurio Registry uses to log users
and the example's token tool in. It is applied by hand, not by an Argo CD Application, and it is not listed in
`../kustomization.yaml`.

| What | Where it comes from |
|---|---|
| Keycloak instance `keycloak` in namespace `keycloak` | Cluster only, installed by hand with the RHBK operator |
| Realm import `kaas-c5-poc-import` | This folder |
| Passwords of the fixture users and the publisher client secret | Secret `keycloak/kaas-c5-realm-bootstrap`, supplied from outside |

```sh
oc apply -f environments/sandbox/keycloak/realm-import.yaml
oc get keycloakrealmimport kaas-c5-poc-import -n keycloak -o jsonpath='{.status.conditions}'
```

A realm import runs once. If the realm already exists, changing this file does nothing on the cluster; change the
realm in Keycloak instead and record it here. The redirect URLs contain the sandbox's apps domain (see
`bootstrap/cluster-settings.md`).
