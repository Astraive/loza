//go:build prometheus_interop

package prometheus

import (
	"bytes"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

func TestPythonPrometheusTextRoundTrip(t *testing.T) {
	_, testFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate interoperability test source")
	}
	repoRoot := filepath.Clean(filepath.Join(filepath.Dir(testFile), "..", "..", "..", "..", ".."))
	pythonSource := filepath.Join(repoRoot, "sdks", "py", "src")
	pythonScript := `import importlib, sys
sys.path.insert(0, sys.argv[1])
module = importlib.import_module(sys.argv[2])
label = sys.argv[3]
metrics = module.MetricsCollector("checkout")
metrics.on_event_dropped(label)
sys.stdout.write(metrics.render_prometheus())
`
	wantLabel := "carriage\rnewline\nbackslash\\quote\" unicode ☃"

	for _, moduleName := range []string{"loza.core.metric", "loza.metrics"} {
		t.Run(moduleName, func(t *testing.T) {
			cmd := exec.Command("python3", "-c", pythonScript, pythonSource, moduleName, wantLabel)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			text, err := cmd.Output()
			if err != nil {
				t.Fatalf("render Python metrics: %v; stderr: %s", err, stderr.String())
			}

			parser := expfmt.NewTextParser(model.UTF8Validation)
			families, err := parser.TextToMetricFamilies(strings.NewReader(string(text)))
			if err != nil {
				t.Fatalf("parse Python exposition: %v\n%s", err, text)
			}
			family := families["checkout_events_dropped_total"]
			if family == nil {
				t.Fatalf("parsed exposition lacks checkout_events_dropped_total:\n%s", text)
			}
			for _, metric := range family.GetMetric() {
				for _, label := range metric.GetLabel() {
					if label.GetName() == "reason" {
						if got := label.GetValue(); got != wantLabel {
							t.Fatalf("parsed reason label = %q, want literal-CR round-trip %q", got, wantLabel)
						}
						return
					}
				}
			}
			t.Fatalf("parsed metric lacks reason label:\n%s", text)
		})
	}
}
