package conversation_test

import (
	"testing"

	"github.com/hxf/im-ddd/pkg/archtest"
)

func TestCleanHexagonalArchitecture(t *testing.T) {
	archtest.AssertServiceCleanHexagonal(t, ".", "github.com/hxf/im-ddd")
}
