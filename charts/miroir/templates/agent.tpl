{{- /* Loopfile base directories, identity-mounted (host path == container
       path) so losetup/reflink see the same path the agent reads from its
       MiroirNode spec. The topology lives in MiroirNode CRs the chart
       cannot see at render time, but hostPath mounts are pod spec — so
       loopfile users list their baseDirs here. DirectoryOrCreate is
       harmless on nodes that don't use the loopfile backend. */ -}}
{{- $loopDirs := .Values.agent.loopfileBaseDirs | default list | uniq }}
{{- if and .Values.drbd.verify.schedule (not .Values.drbd.verify.algorithm) }}
{{- fail "drbd.verify.schedule requires drbd.verify.algorithm — a scheduled verify is meaningless without an arming verify-alg" }}
{{- end }}
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: {{ include "miroir.agentName" . }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "miroir.labels" . | nindent 4 }}
    app.kubernetes.io/component: agent
spec:
  minReadySeconds: {{ .Values.agent.minReadySeconds }}
  selector:
    matchLabels:
      {{- include "miroir.selectorLabels" . | nindent 6 }}
      app.kubernetes.io/component: agent
  template:
    metadata:
      labels:
        {{- include "miroir.labels" . | nindent 8 }}
        app.kubernetes.io/component: agent
        {{- with .Values.agent.podLabels }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      {{- /* No topology checksum: the agent watches its MiroirNode and
      restarts itself when the pool spec drifts from what it booted with. */}}
      {{- with .Values.agent.podAnnotations }}
      annotations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
    spec:
      serviceAccountName: {{ include "miroir.agentName" . }}
      hostNetwork: true
      dnsPolicy: ClusterFirstWithHostNet
      hostPID: true
      {{- include "miroir.imagePullSecrets" . | nindent 6 }}
      priorityClassName: system-node-critical
      terminationGracePeriodSeconds: 60
      tolerations:
        - operator: Exists
      containers:
        - name: agent
          image: {{ include "miroir.agentImage" . }}
          imagePullPolicy: {{ include "miroir.agentImagePullPolicy" . }}
          args:
            - --mode=agent
            - --csi-socket=/csi/csi.sock
            - --metrics-bind-address=:9810
            - --pool-stats-interval={{ .Values.agent.poolStatsInterval }}
            - --volume-workers={{ .Values.agent.volumeWorkers }}
            - --drbd-key-secret={{ include "miroir.drbdKeySecretName" . }}
            {{- if and .Values.drbd.verify.schedule (not .Values.drbd.verify.suspend) }}
            - --verify-schedule={{ .Values.drbd.verify.schedule }}
            {{- end }}
            - --zap-log-level={{ .Values.logging.level }}
            - --zap-encoder={{ .Values.logging.format }}
            {{- with .Values.agent.extraArgs }}
            {{- toYaml . | nindent 12 }}
            {{- end }}
          env:
            - name: NODE_NAME
              valueFrom:
                fieldRef:
                  fieldPath: spec.nodeName
            - name: POD_NAMESPACE
              valueFrom:
                fieldRef:
                  fieldPath: metadata.namespace
            {{- with .Values.agent.extraEnv }}
            {{- toYaml . | nindent 12 }}
            {{- end }}
          securityContext:
            privileged: true
          ports:
            - name: metrics
              containerPort: 9810
          livenessProbe:
            httpGet: { path: /healthz, port: metrics }
            initialDelaySeconds: 15
            periodSeconds: 20
          readinessProbe:
            httpGet: { path: /readyz, port: metrics }
            initialDelaySeconds: 5
            periodSeconds: 10
          lifecycle:
            preStop:
              exec:
                # Last-resort unblock if the agent's in-process shutdown
                # demote (agent.ShutdownDownSecondaries) never ran — a
                # wedged agent or a missed early-signal path. Force-
                # demotes every DRBD resource so the OS can tear down
                # storage pools without EIO wedging the reboot. Gated on
                # the cordon sentinel the agent mirrors from the node's
                # unschedulable state (agent.CordonSentinelPath): preStop
                # runs on EVERY pod termination, and an ungated force-
                # demote would EIO every in-use volume on a routine chart
                # rollout or pod restart. The agent container is
                # privileged with drbdadm in PATH.
                command:
                  - /bin/sh
                  - -c
                  - "if [ -f /run/miroir/cordoned ]; then drbdadm secondary all --force 2>/dev/null; sleep 5; fi"
          resources: {{- toYaml .Values.agent.resources | nindent 12 }}
          volumeMounts:
            - name: socket-dir
              mountPath: /csi
            - name: kubelet
              mountPath: {{ .Values.agent.kubeletDir }}
              mountPropagation: Bidirectional
            - name: dev
              mountPath: /dev
            - name: run-udev
              mountPath: /run/udev
              readOnly: true
            - name: run-lvm
              mountPath: /run/lvm
            - name: modules
              mountPath: /lib/modules
              readOnly: true
            - name: drbd-cfg
              mountPath: /etc/drbd.d
            - name: drbd-global-conf
              mountPath: /etc/drbd.d/global_common.conf
              subPath: global_common.conf
              readOnly: true
{{- range $i, $dir := $loopDirs }}
            - name: loopfile-base-{{ $i }}
              mountPath: {{ $dir }}
{{- end }}
        - name: node-driver-registrar
          image: {{ .Values.agent.registrar.image }}
          args:
            - --csi-address=/csi/csi.sock
            - --kubelet-registration-path={{ .Values.agent.kubeletDir }}/plugins/miroir.home-operations.com/csi.sock
          resources: {{- toYaml .Values.agent.registrar.resources | nindent 12 }}
          volumeMounts:
            - name: socket-dir
              mountPath: /csi
            - name: registration
              mountPath: /registration
      volumes:
        - name: socket-dir
          hostPath:
            path: {{ .Values.agent.kubeletDir }}/plugins/miroir.home-operations.com
            type: DirectoryOrCreate
        - name: registration
          hostPath:
            path: {{ .Values.agent.kubeletDir }}/plugins_registry
            type: Directory
        - name: kubelet
          hostPath:
            path: {{ .Values.agent.kubeletDir }}
            type: Directory
        - name: dev
          hostPath:
            path: /dev
            type: Directory
        - name: run-udev
          hostPath:
            path: /run/udev
            type: Directory
        - name: run-lvm
          hostPath:
            path: /run/lvm
            type: DirectoryOrCreate
        - name: modules
          hostPath:
            path: /lib/modules
        - name: drbd-cfg
          hostPath:
            path: /var/lib/miroir-drbd.d
            type: DirectoryOrCreate
        - name: drbd-global-conf
          configMap:
            name: {{ include "miroir.drbdConfigName" . }}
            items:
              - key: global_common.conf
                path: global_common.conf
{{- range $i, $dir := $loopDirs }}
        - name: loopfile-base-{{ $i }}
          hostPath:
            path: {{ $dir }}
            type: DirectoryOrCreate
{{- end }}