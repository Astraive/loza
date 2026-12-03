package zap_test

import (
	"testing"

	zapadapter "github.com/astraive/loza/sdks/go/src/integrations/zap"
	"go.uber.org/zap/zapcore"
)

func TestAdapterCoreSupportsExternalUnkeyedLiteral(t *testing.T) {
	core := zapcore.NewNopCore()
	adapter := zapadapter.AdapterCore{core}
	if adapter.Core != core {
		t.Fatal("AdapterCore literal did not retain its embedded core")
	}
}
