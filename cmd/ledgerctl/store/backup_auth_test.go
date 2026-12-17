package store_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/go-libs/v5/pkg/authn/oidc"
	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/store"
	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	grpcserver "github.com/formancehq/ledger/v3/internal/adapter/grpc"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

type backupCLIAuthServer struct {
	clusterpb.UnimplementedClusterServiceServer

	starts atomic.Int32
	polls  atomic.Int32
}

func (s *backupCLIAuthServer) StartBackup(context.Context, *clusterpb.BackupRequest) (*clusterpb.StartBackupResponse, error) {
	s.starts.Add(1)

	return &clusterpb.StartBackupResponse{JobId: 7, StartedAtAppliedIndex: 42}, nil
}

func (s *backupCLIAuthServer) GetBackupStatus(_ context.Context, req *clusterpb.GetBackupStatusRequest) (*clusterpb.GetBackupStatusResponse, error) {
	s.polls.Add(1)

	return &clusterpb.GetBackupStatusResponse{Entry: &clusterpb.BackupHistoryEntry{
		JobId: 7, StartedAtAppliedIndex: req.GetStartedAtAppliedIndex(), Status: "complete", FilesUploaded: 3,
	}}, nil
}

// Match the operator's --sync workflow against production JWT authorization and
// protobuf RPC policies, so starting successfully cannot hide a denied poll.
func TestBackupCLIAuthenticatedSyncScopes(t *testing.T) {
	t.Parallel()
	for _, readStatus := range []bool{false, true} {
		t.Run(map[bool]string{false: "write only denies polling", true: "write and read complete"}[readStatus], func(t *testing.T) {
			t.Parallel()
			publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
			require.NoError(t, err)
			const keyID = "operator"
			cfg := internalauth.AuthConfig{
				Enabled: true, Service: "ledger", ScopeMapping: internalauth.DefaultMapping("ledger"),
				KeySet:               oidc.NewStaticKeySet(jose.JSONWebKey{Key: publicKey, KeyID: keyID, Algorithm: string(jose.EdDSA), Use: "sig"}),
				Ed25519AllowedScopes: map[string][]string{keyID: {"ledger:WriteCluster", "ledger:ReadCluster"}},
			}
			claims := &oidc.AccessTokenClaims{}
			claims.Subject = "ledger-operator"
			claims.Expiration = oidc.Time(time.Now().Add(time.Hour).Unix())
			claims.Scopes = oidc.SpaceDelimitedArray{"ledger:WriteCluster"}
			if readStatus {
				claims.Scopes = append(claims.Scopes, "ledger:ReadCluster")
			}
			payload, err := json.Marshal(claims)
			require.NoError(t, err)
			signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.EdDSA, Key: &jose.JSONWebKey{Key: privateKey, KeyID: keyID}}, nil)
			require.NoError(t, err)
			signed, err := signer.Sign(payload)
			require.NoError(t, err)
			token, err := signed.CompactSerialize()
			require.NoError(t, err)

			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			require.NoError(t, err)
			server, err := grpcserver.NewServiceServer(grpcserver.ServiceAuthPolicyPublic, cfg, "", 0, logging.Testing(), false, time.Second, nil, true, grpcserver.WithListener(listener))
			require.NoError(t, err)
			service := &backupCLIAuthServer{}
			clusterpb.RegisterClusterServiceServer(server.GetServer(), service)
			servicepb.RegisterBucketServiceServer(server.GetServer(), &servicepb.UnimplementedBucketServiceServer{})
			require.NoError(t, server.Listen())
			done := make(chan error, 1)
			go func() { done <- server.Serve() }()
			t.Cleanup(func() { require.NoError(t, server.Stop()); require.NoError(t, <-done) })

			cmd := store.NewBackupCommand()
			cmd.Flags().String("server", listener.Addr().String(), "")
			cmd.Flags().Bool("insecure", true, "")
			cmd.Flags().String("auth-token", token, "")
			cmd.Flags().String("result-file", "", "")
			cmd.SetOut(io.Discard)
			cmd.SetErr(io.Discard)
			resultPath := filepath.Join(t.TempDir(), "result.json")
			require.NoError(t, os.WriteFile(resultPath, nil, 0o600))
			cmd.SetArgs([]string{"--driver", "s3", "--s3-bucket", "bucket", "--sync", "--json", "--result-file", resultPath})
			err = cmd.Execute()
			require.EqualValues(t, 1, service.starts.Load())
			if readStatus {
				require.NoError(t, err)
				require.EqualValues(t, 1, service.polls.Load())
				data, err := os.ReadFile(resultPath)
				require.NoError(t, err)
				var result map[string]any
				require.NoError(t, json.Unmarshal(data, &result))
				require.Equal(t, float64(3), result["filesUploaded"])
			} else {
				require.ErrorContains(t, err, "reading backup status failed")
				require.ErrorContains(t, err, "missing required scope (required: [ledger:ReadCluster])")
				require.Zero(t, service.polls.Load(), "authorization must reject before backend entry")
			}
		})
	}
}
