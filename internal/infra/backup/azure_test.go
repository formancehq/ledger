//go:build azure

package backup

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/stretchr/testify/require"
)

func TestAzureFileExistsUsesBlobProperties(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)

			return
		}
		if r.URL.Path != "/account/container/present" {
			w.Header().Set("X-Ms-Error-Code", string(bloberror.BlobNotFound))
			w.WriteHeader(http.StatusNotFound)

			return
		}
		w.Header().Set("ETag", `"present"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	cred, err := azblob.NewSharedKeyCredential("account", base64.StdEncoding.EncodeToString([]byte("secret")))
	require.NoError(t, err)
	client, err := azblob.NewClientWithSharedKeyCredential(server.URL+"/account", cred, nil)
	require.NoError(t, err)
	storage := NewAzureStorage(client, "container")
	exists, err := storage.FileExists(t.Context(), "present")
	require.NoError(t, err)
	require.True(t, exists)
	exists, err = storage.FileExists(t.Context(), "missing")
	require.NoError(t, err)
	require.False(t, exists)
}

func TestAzureConditionalManifest(t *testing.T) {
	t.Parallel()
	const oldETag = `"previous"`
	var observed []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			w.Header().Set("ETag", oldETag)
			_, _ = io.WriteString(w, "manifest")

			return
		}
		observed = append(observed, r.Header.Get("If-Match")+"/"+r.Header.Get("If-None-Match"))
		if r.Header.Get("If-Match") == oldETag {
			w.Header().Set("ETag", `"next"`)
			w.WriteHeader(http.StatusCreated)

			return
		}
		w.Header().Set("X-Ms-Error-Code", string(bloberror.ConditionNotMet))
		w.WriteHeader(http.StatusPreconditionFailed)
	}))
	defer server.Close()
	cred, err := azblob.NewSharedKeyCredential("account", base64.StdEncoding.EncodeToString([]byte("secret")))
	require.NoError(t, err)
	client, err := azblob.NewClientWithSharedKeyCredential(server.URL+"/account", cred, nil)
	require.NoError(t, err)
	storage := NewAzureStorage(client, "container")
	reader, version, err := storage.GetVersionedFile(context.Background(), "manifest")
	require.NoError(t, err)
	data, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.Equal(t, "manifest", string(data))
	require.Equal(t, oldETag, version)
	require.ErrorIs(t, storage.PutFileIfVersion(context.Background(), "manifest", strings.NewReader("new"), 3, ""), ErrManifestVersionChanged)
	require.NoError(t, storage.PutFileIfVersion(context.Background(), "manifest", strings.NewReader("new"), 3, version))
	require.Equal(t, []string{"/*", oldETag + "/"}, observed)
}

func TestMapDownloadErr(t *testing.T) {
	t.Parallel()

	otherErr := errors.New("boom")

	tests := []struct {
		name         string
		err          error
		wantNotFound bool
	}{
		{
			name:         "blob not found maps to ErrFileNotFound",
			err:          &azcore.ResponseError{ErrorCode: string(bloberror.BlobNotFound)},
			wantNotFound: true,
		},
		{
			name:         "container not found maps to ErrFileNotFound",
			err:          &azcore.ResponseError{ErrorCode: string(bloberror.ContainerNotFound)},
			wantNotFound: true,
		},
		{
			name:         "other response error is preserved",
			err:          &azcore.ResponseError{ErrorCode: string(bloberror.AuthenticationFailed)},
			wantNotFound: false,
		},
		{
			name:         "non-azure error is preserved",
			err:          otherErr,
			wantNotFound: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := mapDownloadErr("backups/manifest.json", tc.err)
			require.Error(t, got)
			require.Contains(t, got.Error(), "backups/manifest.json")

			if tc.wantNotFound {
				require.ErrorIs(t, got, ErrFileNotFound)
			} else {
				require.NotErrorIs(t, got, ErrFileNotFound)
				require.ErrorIs(t, got, tc.err)
			}
		})
	}
}

func TestMapDownloadErrWrapsOriginal(t *testing.T) {
	t.Parallel()

	// A wrapped (not bare) ResponseError must still be detected via errors.As.
	wrapped := fmt.Errorf("layer: %w", &azcore.ResponseError{ErrorCode: string(bloberror.BlobNotFound)})

	got := mapDownloadErr("key", wrapped)
	require.ErrorIs(t, got, ErrFileNotFound)
}
