{{- define "eventflow.database" -}}
- name: POSTGRES_PASSWORD
  valueFrom:
    secretKeyRef: {name: database, key: password}
# At most 25 steady-state pods x 3 connections, allowing room for rollouts.
- name: DATABASE_URL
  value: "postgres://eventflow:$(POSTGRES_PASSWORD)@db/eventflow?sslmode=disable&pool_max_conns=3"
{{- end }}

{{- define "eventflow.security" -}}
runAsNonRoot: true
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: ["ALL"]
seccompProfile:
  type: RuntimeDefault
{{- end }}
