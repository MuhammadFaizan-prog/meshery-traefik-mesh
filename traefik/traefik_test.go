package traefik

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/layer5io/meshery-adapter-library/adapter"
	adapterconfig "github.com/layer5io/meshery-adapter-library/config"
	"github.com/layer5io/meshery-adapter-library/meshes"
	"github.com/layer5io/meshery-adapter-library/status"
	internalconfig "github.com/layer5io/meshery-traefik-mesh/internal/config"
	"github.com/layer5io/meshkit/logger"
	"github.com/layer5io/meshkit/utils/events"
)

// fixedOperations is a config that only holds the operations.
type fixedOperations struct {
	adapterconfig.Handler
	operations adapter.Operations
}

func (f fixedOperations) GetObject(_ string, result interface{}) error {
	if ops, ok := result.(*adapter.Operations); ok {
		*ops = f.operations
	}
	return nil
}

// When GitHub cannot be reached at startup there is no version to install. That
// used to crash the whole adapter instead of failing the one operation.
func TestApplyOperationWithoutVersions(t *testing.T) {
	log, err := logger.New("traefik test", logger.Options{Format: logger.SyslogLogFormat})
	if err != nil {
		t.Fatal(err)
	}
	for name, versions := range map[string][]adapter.Version{
		"empty": {},
		"blank": {"", "", ""}, // what getLatestReleaseNames(3) starts with
	} {
		for _, isDel := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s delete=%t", name, isDel), func(t *testing.T) {
				streamer := events.NewEventStreamer()
				received := make(chan interface{}, 1)
				streamer.Subscribe(received)
				want := "Error while " + status.Installing + " Traefik service mesh"
				if isDel {
					want = "Error while " + status.Removing + " Traefik service mesh"
				}
				mesh := &Mesh{Adapter: adapter.Adapter{
					Config: fixedOperations{operations: adapter.Operations{
						internalconfig.TraefikMeshOperation: &adapter.Operation{Versions: versions},
					}},
					Log:           log,
					EventStreamer: streamer,
				}}

				if err := mesh.ApplyOperation(context.Background(), adapter.OperationRequest{OperationName: internalconfig.TraefikMeshOperation, IsDeleteOperation: isDel}); err != nil {
					t.Fatal(err)
				}
				select {
				case got := <-received:
					event, ok := got.(*meshes.EventsResponse)
					if !ok {
						t.Fatalf("unexpected event %T", got)
					}
					if event.Summary != want {
						t.Errorf("summary = %q, want %q", event.Summary, want)
					}
					if event.ErrorCode != ErrFetchTraefikVersionsCode {
						t.Errorf("error code = %q, want %q", event.ErrorCode, ErrFetchTraefikVersionsCode)
					}
				case <-time.After(30 * time.Second):
					t.Fatal("no event received")
				}
			})
		}
	}
}

func TestTraefikVersionIsTheFirstOne(t *testing.T) {
	version, err := traefikVersion(adapter.Operations{
		internalconfig.TraefikMeshOperation: &adapter.Operation{Versions: []adapter.Version{"v1.4.8", "v1.4.7", ""}},
	})
	if err != nil || version != "v1.4.8" {
		t.Errorf("traefikVersion = %q, %v, want v1.4.8", version, err)
	}
}
