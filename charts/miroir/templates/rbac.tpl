apiVersion: v1
kind: ServiceAccount
metadata:
  name: {{ include "miroir.controllerName" . }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "miroir.labels" . | nindent 4 }}
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {{ include "miroir.agentName" . }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "miroir.labels" . | nindent 4 }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ include "miroir.controllerName" . }}
  labels:
    {{- include "miroir.labels" . | nindent 4 }}
rules:
  - apiGroups: ["miroir.home-operations.com"]
    resources: ["miroirvolumes", "miroirsnapshots", "miroirsnapshotgroups"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  - apiGroups: ["miroir.home-operations.com"]
    resources: ["miroirvolumes/status", "miroirsnapshots/status", "miroirsnapshotgroups/status"]
    verbs: ["get", "update", "patch"]
  {{- /* create/patch: the node-group reconciler materializes MiroirNodes
      (never deletes — orphaning is the contract). */}}
  - apiGroups: ["miroir.home-operations.com"]
    resources: ["miroirnodes"]
    verbs: ["get", "list", "watch", "create", "patch"]
  {{- /* The AddressConflict condition (cross-object topology rule). */}}
  - apiGroups: ["miroir.home-operations.com"]
    resources: ["miroirnodes/status"]
    verbs: ["get", "update", "patch"]
  - apiGroups: ["miroir.home-operations.com"]
    resources: ["miroirnodegroups"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["miroir.home-operations.com"]
    resources: ["miroirnodegroups/status"]
    verbs: ["get", "update", "patch"]
  - apiGroups: [""]
    resources: ["nodes"]
    verbs: ["get", "list", "watch"]
  - apiGroups: [""]
    resources: ["persistentvolumes"]
    verbs: ["get", "list", "watch", "create", "delete", "patch"]
  - apiGroups: [""]
    resources: ["persistentvolumeclaims"]
    verbs: ["get", "list", "watch", "update"]
  - apiGroups: ["storage.k8s.io"]
    resources: ["storageclasses"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["storage.k8s.io"]
    resources: ["csinodes"]
    verbs: ["get", "list", "watch"]
  - apiGroups: [""]
    resources: ["events"]
    verbs: ["list", "watch", "create", "update", "patch"]
  {{- /* controller-runtime's event recorder writes events.k8s.io/v1, not
         core v1; without this grant every recorded event is dropped with
         Forbidden. The core-group rule above stays for the CSI sidecars. */}}
  - apiGroups: ["events.k8s.io"]
    resources: ["events"]
    verbs: ["create", "patch"]
  - apiGroups: ["snapshot.storage.k8s.io"]
    resources: ["volumesnapshotclasses", "volumesnapshots"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["snapshot.storage.k8s.io"]
    resources: ["volumesnapshotcontents"]
    verbs: ["get", "list", "watch", "update", "patch"]
  - apiGroups: ["snapshot.storage.k8s.io"]
    resources: ["volumesnapshotcontents/status"]
    verbs: ["update", "patch"]
  - apiGroups: ["groupsnapshot.storage.k8s.io"]
    resources: ["volumegroupsnapshotclasses"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["groupsnapshot.storage.k8s.io"]
    resources: ["volumegroupsnapshotcontents"]
    verbs: ["get", "list", "watch", "update", "patch"]
  - apiGroups: ["groupsnapshot.storage.k8s.io"]
    resources: ["volumegroupsnapshotcontents/status"]
    verbs: ["update", "patch"]
  - apiGroups: [""]
    resources: ["persistentvolumeclaims/status"]
    verbs: ["update", "patch"]
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["get", "list", "watch"]
  {{- if .Values.storageCapacity.enabled }}
  - apiGroups: ["storage.k8s.io"]
    resources: ["csistoragecapacities"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  - apiGroups: ["apps"]
    resources: ["replicasets"]
    verbs: ["get"]
  {{- end }}
  {{- if eq (include "miroir.leaderElectionEnabled" .) "true" }}
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  {{- end }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: {{ include "miroir.controllerName" . }}
  labels:
    {{- include "miroir.labels" . | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: {{ include "miroir.controllerName" . }}
subjects:
  - kind: ServiceAccount
    name: {{ include "miroir.controllerName" . }}
    namespace: {{ .Release.Namespace }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ include "miroir.agentName" . }}
  labels:
    {{- include "miroir.labels" . | nindent 4 }}
rules:
  - apiGroups: ["miroir.home-operations.com"]
    resources: ["miroirvolumes", "miroirsnapshots", "miroirsnapshotgroups"]
    verbs: ["get", "list", "watch", "update"]
  - apiGroups: ["miroir.home-operations.com"]
    resources: ["miroirvolumes/status", "miroirsnapshots/status", "miroirsnapshotgroups/status"]
    verbs: ["get", "patch"]
  {{- /* Read-only on the spec: MiroirNode specs are operator-applied desired
         state; the agent reads its own at startup, watches it for drift,
         and publishes pool capacity through the status subresource only. */}}
  - apiGroups: ["miroir.home-operations.com"]
    resources: ["miroirnodes"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["miroir.home-operations.com"]
    resources: ["miroirnodes/status"]
    verbs: ["get", "update", "patch"]
  - apiGroups: [""]
    resources: ["events"]
    verbs: ["create", "patch"]
  - apiGroups: ["events.k8s.io"]
    resources: ["events"]
    verbs: ["create", "patch"]
  - apiGroups: [""]
    resources: ["nodes"]
    verbs: ["get", "list", "watch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: {{ include "miroir.agentName" . }}
  labels:
    {{- include "miroir.labels" . | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: {{ include "miroir.agentName" . }}
subjects:
  - kind: ServiceAccount
    name: {{ include "miroir.agentName" . }}
    namespace: {{ .Release.Namespace }}
{{- if .Values.gateway.enabled }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: {{ include "miroir.controllerName" . }}-gateway
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "miroir.labels" . | nindent 4 }}
rules:
  - apiGroups: ["apps"]
    resources: ["deployments"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  - apiGroups: [""]
    resources: ["services"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: {{ include "miroir.controllerName" . }}-gateway
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "miroir.labels" . | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: {{ include "miroir.controllerName" . }}-gateway
subjects:
  - kind: ServiceAccount
    name: {{ include "miroir.controllerName" . }}
    namespace: {{ .Release.Namespace }}
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {{ include "miroir.gatewayName" . }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "miroir.labels" . | nindent 4 }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ include "miroir.gatewayName" . }}
  labels:
    {{- include "miroir.labels" . | nindent 4 }}
rules:
  - apiGroups: ["miroir.home-operations.com"]
    resources: ["miroirvolumes"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["miroir.home-operations.com"]
    resources: ["miroirvolumes/status"]
    verbs: ["get", "patch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: {{ include "miroir.gatewayName" . }}
  labels:
    {{- include "miroir.labels" . | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: {{ include "miroir.gatewayName" . }}
subjects:
  - kind: ServiceAccount
    name: {{ include "miroir.gatewayName" . }}
    namespace: {{ .Release.Namespace }}
{{- end }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: {{ include "miroir.controllerName" . }}-drbd-key
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "miroir.labels" . | nindent 4 }}
rules:
  - apiGroups: [""]
    resources: ["secrets"]
    resourceNames: [{{ include "miroir.drbdKeySecretName" . | quote }}]
    verbs: ["get"]
  {{- /* RBAC cannot restrict create to a resource name. */}}
  - apiGroups: [""]
    resources: ["secrets"]
    verbs: ["create"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: {{ include "miroir.controllerName" . }}-drbd-key
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "miroir.labels" . | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: {{ include "miroir.controllerName" . }}-drbd-key
subjects:
  - kind: ServiceAccount
    name: {{ include "miroir.controllerName" . }}
    namespace: {{ .Release.Namespace }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: {{ include "miroir.agentName" . }}-drbd-key
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "miroir.labels" . | nindent 4 }}
rules:
  - apiGroups: [""]
    resources: ["secrets"]
    resourceNames: [{{ include "miroir.drbdKeySecretName" . | quote }}]
    verbs: ["get"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: {{ include "miroir.agentName" . }}-drbd-key
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "miroir.labels" . | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: {{ include "miroir.agentName" . }}-drbd-key
subjects:
  - kind: ServiceAccount
    name: {{ include "miroir.agentName" . }}
    namespace: {{ .Release.Namespace }}
