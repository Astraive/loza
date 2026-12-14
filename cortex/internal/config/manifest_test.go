package config

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"gopkg.in/yaml.v3"
)

type cortexK8sPodSecurityContext struct {
	RunAsNonRoot *bool  `yaml:"runAsNonRoot"`
	RunAsUser    *int64 `yaml:"runAsUser"`
	FSGroup      *int64 `yaml:"fsGroup"`
}

type cortexK8sCapabilities struct {
	Drop []string `yaml:"drop"`
}

type cortexK8sContainerSecurityContext struct {
	Capabilities             *cortexK8sCapabilities `yaml:"capabilities"`
	AllowPrivilegeEscalation *bool                  `yaml:"allowPrivilegeEscalation"`
	ReadOnlyRootFilesystem   *bool                  `yaml:"readOnlyRootFilesystem"`
}

type cortexK8sKeyRef struct {
	Name string `yaml:"name"`
	Key  string `yaml:"key"`
}

type cortexK8sEnvVarSource struct {
	ConfigMapKeyRef *cortexK8sKeyRef `yaml:"configMapKeyRef"`
	SecretKeyRef    *cortexK8sKeyRef `yaml:"secretKeyRef"`
}

type cortexK8sEnvVar struct {
	Name      string                 `yaml:"name"`
	Value     string                 `yaml:"value"`
	ValueFrom *cortexK8sEnvVarSource `yaml:"valueFrom"`
}

type cortexK8sEnvFromSource struct {
	ConfigMapRef *struct {
		Name string `yaml:"name"`
	} `yaml:"configMapRef"`
}

type cortexK8sContainer struct {
	Name            string                             `yaml:"name"`
	EnvFrom         []cortexK8sEnvFromSource           `yaml:"envFrom"`
	Env             []cortexK8sEnvVar                  `yaml:"env"`
	SecurityContext *cortexK8sContainerSecurityContext `yaml:"securityContext"`
}

type cortexK8sDeployment struct {
	APIVersion string `yaml:"apiVersion"`
	Kind       string `yaml:"kind"`
	Metadata   struct {
		Name string `yaml:"name"`
	} `yaml:"metadata"`
	Spec struct {
		Template struct {
			Spec struct {
				SecurityContext *cortexK8sPodSecurityContext `yaml:"securityContext"`
				Containers      []cortexK8sContainer         `yaml:"containers"`
			} `yaml:"spec"`
		} `yaml:"template"`
	} `yaml:"spec"`
}

type cortexK8sConfigMap struct {
	APIVersion string `yaml:"apiVersion"`
	Kind       string `yaml:"kind"`
	Metadata   struct {
		Name string `yaml:"name"`
	} `yaml:"metadata"`
	Data map[string]string `yaml:"data"`
}

func assertCortexHardenedSecurityContext(t *testing.T, manifest string, podSC *cortexK8sPodSecurityContext, ctrSC *cortexK8sContainerSecurityContext) {
	t.Helper()
	if podSC == nil {
		t.Fatalf("%s: pod securityContext is nil", manifest)
	}
	if podSC.RunAsNonRoot == nil || !*podSC.RunAsNonRoot {
		t.Errorf("%s: pod securityContext.runAsNonRoot must be true", manifest)
	}
	if podSC.RunAsUser == nil || *podSC.RunAsUser != 10001 {
		t.Errorf("%s: pod securityContext.runAsUser = %v, want 10001", manifest, podSC.RunAsUser)
	}
	if podSC.FSGroup == nil || *podSC.FSGroup != 10001 {
		t.Errorf("%s: pod securityContext.fsGroup = %v, want 10001", manifest, podSC.FSGroup)
	}

	if ctrSC == nil {
		t.Fatalf("%s: container securityContext is nil", manifest)
	}
	if ctrSC.AllowPrivilegeEscalation == nil || *ctrSC.AllowPrivilegeEscalation {
		t.Errorf("%s: container securityContext.allowPrivilegeEscalation must be false", manifest)
	}
	if ctrSC.ReadOnlyRootFilesystem == nil || !*ctrSC.ReadOnlyRootFilesystem {
		t.Errorf("%s: container securityContext.readOnlyRootFilesystem must be true", manifest)
	}
	if ctrSC.Capabilities == nil || !slices.Contains(ctrSC.Capabilities.Drop, "ALL") {
		t.Errorf("%s: container securityContext.capabilities.drop must include ALL", manifest)
	}
}

func assertCortexSecretEnvWiring(t *testing.T, manifest string, env []cortexK8sEnvVar) map[string]cortexK8sEnvVar {
	t.Helper()
	byName := make(map[string]cortexK8sEnvVar, len(env))
	for _, e := range env {
		byName[e.Name] = e
	}
	for _, secretName := range []string{"CORTEX_POSTGRES_PASSWORD", "CORTEX_API_KEYS", "CORTEX_HMAC_SECRET"} {
		e, ok := byName[secretName]
		if !ok {
			t.Errorf("%s: missing required env var %q", manifest, secretName)
			continue
		}
		if e.Value != "" {
			t.Errorf("%s: env var %q must not hardcode a literal value", manifest, secretName)
		}
		if e.ValueFrom == nil || e.ValueFrom.SecretKeyRef == nil || e.ValueFrom.SecretKeyRef.Name == "" || e.ValueFrom.SecretKeyRef.Key == "" {
			t.Errorf("%s: env var %q must be wired via secretKeyRef", manifest, secretName)
		}
	}
	return byName
}

func syntheticCortexSecretValue(envName string) string {
	switch envName {
	case "CORTEX_POSTGRES_PASSWORD":
		return "test-postgres-password"
	case "CORTEX_API_KEYS":
		return "admin:test-admin-key-value:admin"
	case "CORTEX_HMAC_SECRET":
		return "test-hmac-secret-value-for-production"
	default:
		return "test-secret-value"
	}
}

func TestCortexDeploymentAndConfigMapManifests(t *testing.T) {
	configsDir := filepath.Join("..", "..", "configs")

	depBytes, err := os.ReadFile(filepath.Join(configsDir, "cortex-deployment.yaml"))
	if err != nil {
		t.Fatalf("read cortex-deployment.yaml: %v", err)
	}
	var dep cortexK8sDeployment
	if err := yaml.Unmarshal(depBytes, &dep); err != nil {
		t.Fatalf("unmarshal cortex-deployment.yaml: %v", err)
	}

	cmBytes, err := os.ReadFile(filepath.Join(configsDir, "cortex-configmap.yaml"))
	if err != nil {
		t.Fatalf("read cortex-configmap.yaml: %v", err)
	}
	var cm cortexK8sConfigMap
	if err := yaml.Unmarshal(cmBytes, &cm); err != nil {
		t.Fatalf("unmarshal cortex-configmap.yaml: %v", err)
	}

	if len(dep.Spec.Template.Spec.Containers) != 1 {
		t.Fatalf("cortex-deployment.yaml containers count = %d, want 1", len(dep.Spec.Template.Spec.Containers))
	}
	ctr := dep.Spec.Template.Spec.Containers[0]

	assertCortexHardenedSecurityContext(t, "cortex-deployment.yaml", dep.Spec.Template.Spec.SecurityContext, ctr.SecurityContext)
	assertCortexSecretEnvWiring(t, "cortex-deployment.yaml", ctr.Env)

	var referencesConfigMap bool
	for _, ef := range ctr.EnvFrom {
		if ef.ConfigMapRef != nil && ef.ConfigMapRef.Name == cm.Metadata.Name {
			referencesConfigMap = true
		}
	}
	if !referencesConfigMap {
		t.Fatalf("cortex-deployment.yaml envFrom must reference configMap %q", cm.Metadata.Name)
	}

	// Simulate pod environment in production mode using ConfigMap data + secretKeyRef env vars.
	changeWorkingDirectory(t, t.TempDir())
	t.Setenv("CORTEX_ENV", "production")
	for k, v := range cm.Data {
		t.Setenv(k, v)
	}
	for _, e := range ctr.Env {
		if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil {
			t.Setenv(e.Name, syntheticCortexSecretValue(e.Name))
		} else if e.Value != "" {
			t.Setenv(e.Name, e.Value)
		}
	}

	cfg, err := Default()
	if err != nil {
		t.Fatalf("Default() with cortex-deployment.yaml + cortex-configmap.yaml in production mode: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() failed: %v", err)
	}
	if !cfg.Authentication.Enabled {
		t.Fatal("expected authentication.enabled = true")
	}
	if cfg.Authentication.HMACSecret == "" {
		t.Fatal("expected authentication.hmac_secret to be populated from CORTEX_HMAC_SECRET")
	}
}

func TestCortexK8sBundleManifest(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "configs", "k8s.yaml"))
	if err != nil {
		t.Fatalf("read k8s.yaml: %v", err)
	}

	var dep *cortexK8sDeployment
	var cm *cortexK8sConfigMap

	dec := yaml.NewDecoder(bytes.NewReader(raw))
	for {
		var node yaml.Node
		err := dec.Decode(&node)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("decode k8s.yaml document: %v", err)
		}
		var header struct {
			Kind string `yaml:"kind"`
		}
		if err := node.Decode(&header); err != nil {
			t.Fatalf("decode k8s.yaml kind: %v", err)
		}
		switch header.Kind {
		case "Deployment":
			var d cortexK8sDeployment
			if err := node.Decode(&d); err != nil {
				t.Fatalf("decode Deployment from k8s.yaml: %v", err)
			}
			dep = &d
		case "ConfigMap":
			var c cortexK8sConfigMap
			if err := node.Decode(&c); err != nil {
				t.Fatalf("decode ConfigMap from k8s.yaml: %v", err)
			}
			cm = &c
		}
	}

	if dep == nil {
		t.Fatal("k8s.yaml missing Deployment document")
	}
	if cm == nil {
		t.Fatal("k8s.yaml missing ConfigMap document")
	}
	if len(dep.Spec.Template.Spec.Containers) != 1 {
		t.Fatalf("k8s.yaml containers count = %d, want 1", len(dep.Spec.Template.Spec.Containers))
	}
	ctr := dep.Spec.Template.Spec.Containers[0]

	assertCortexHardenedSecurityContext(t, "k8s.yaml", dep.Spec.Template.Spec.SecurityContext, ctr.SecurityContext)
	envByName := assertCortexSecretEnvWiring(t, "k8s.yaml", ctr.Env)

	if authEnv, ok := envByName["CORTEX_AUTH_ENABLED"]; !ok || authEnv.Value != "true" {
		t.Errorf("k8s.yaml must set CORTEX_AUTH_ENABLED=true, got %+v", authEnv)
	}

	// Simulate pod environment in production mode.
	changeWorkingDirectory(t, t.TempDir())
	t.Setenv("CORTEX_ENV", "production")
	for _, e := range ctr.Env {
		switch {
		case e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil:
			t.Setenv(e.Name, syntheticCortexSecretValue(e.Name))
		case e.ValueFrom != nil && e.ValueFrom.ConfigMapKeyRef != nil:
			ref := e.ValueFrom.ConfigMapKeyRef
			if ref.Name != cm.Metadata.Name {
				t.Fatalf("k8s.yaml env %q references unknown ConfigMap %q", e.Name, ref.Name)
			}
			val, ok := cm.Data[ref.Key]
			if !ok {
				t.Fatalf("k8s.yaml env %q references missing ConfigMap key %q", e.Name, ref.Key)
			}
			t.Setenv(e.Name, val)
		case e.Value != "":
			t.Setenv(e.Name, e.Value)
		}
	}

	cfg, err := Default()
	if err != nil {
		t.Fatalf("Default() with k8s.yaml in production mode: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() failed for k8s.yaml: %v", err)
	}
	if !cfg.Authentication.Enabled {
		t.Fatal("expected authentication.enabled = true for k8s.yaml")
	}
	if cfg.Authentication.HMACSecret == "" {
		t.Fatal("expected authentication.hmac_secret to be populated for k8s.yaml")
	}
}
