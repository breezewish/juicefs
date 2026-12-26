package cmd

import (
	"archive/tar"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/stretchr/testify/require"
)

func TestRun9ReadViewDeniedPathsAreSeenButNotRead(t *testing.T) {
	root, state, workspace := newRun9ReadViewTestFS(t), newRun9ReadViewTestFS(t), newRun9ReadViewTestFS(t)
	ctx := meta.NewContext(1, 0, []uint32{0})
	for _, directory := range []string{"/rootfs", "/rootfs/home", "/rootfs/home/ubuntu", "/rootfs/home/ubuntu/.ssh"} {
		require.Zero(t, root.Mkdir(ctx, directory, 0o755, 0))
	}
	require.Zero(t, state.Mkdir(ctx, "/rootfs", 0o755, 0))
	require.Zero(t, workspace.Mkdir(ctx, "/rootfs", 0o755, 0))
	require.Zero(t, workspace.Mkdir(ctx, "/rootfs/keys", 0o755, 0))
	writeRun9ReadViewTestFile(t, root, ctx, "/rootfs/home/ubuntu/.ssh/id", "secret")
	writeRun9ReadViewTestFile(t, root, ctx, "/rootfs/home/ubuntu/.netrc", "secret")
	writeRun9ReadViewTestFile(t, root, ctx, "/rootfs/home/ubuntu/notes.txt", "notes")
	writeRun9ReadViewTestFile(t, state, ctx, "/rootfs/token", "secret")
	writeRun9ReadViewTestFile(t, workspace, ctx, "/rootfs/keys/id", "secret")
	writeRun9ReadViewTestFile(t, workspace, ctx, "/rootfs/main.go", "main")
	require.Zero(t, root.Symlink(ctx, ".ssh", "/rootfs/home/ubuntu/ssh"))
	require.Zero(t, workspace.Symlink(ctx, "../.state/token", "/rootfs/to-state"))
	mounted, err := newRun9MountedReadFilesystem(ctx, root, []run9ReadMount{{data: state, mount: "/home/ubuntu/.state"}, {data: workspace, mount: "/home/ubuntu/workspace"}})
	require.NoError(t, err)
	handler := &run9ReadViewHandler{fs: mounted, generation: 7, dataMounts: []string{mounted.volumes[0].mount, mounted.volumes[1].mount}}
	// A folder, a file, a Volume, a folder inside a Volume and a path the Box
	// does not have.
	deny := base64.RawURLEncoding.EncodeToString([]byte(`[".ssh",".netrc",".state","workspace/keys",".aws"]`))
	serve := func(method, resource, deny string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(method, resource, nil)
		request.Header.Set(run9ReadViewRootHeader, "/home/ubuntu")
		request.Header.Set(run9ReadViewDenyHeader, deny)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		require.Equal(t, deny, response.Header().Get(run9ReadViewDenyHeader), "every answer confirms the list")
		return response
	}

	for _, resource := range []string{
		"/.ssh", "/.ssh/id", "/.ssh/missing", "/.netrc", "/.state", "/.state/token", "/workspace/keys", "/workspace/keys/id", "/.aws",
		"/ssh", "/ssh/id", "/workspace/to-state",
	} {
		require.Equal(t, http.StatusForbidden, serve(http.MethodGet, resource, deny).Code, resource)
		require.Equal(t, http.StatusForbidden, serve(http.MethodHead, resource, deny).Code, resource)
		require.Equal(t, http.StatusForbidden, serve(http.MethodGet, resource+"?list=1", deny).Code, resource)
		require.Equal(t, http.StatusForbidden, serve(http.MethodGet, resource+"?glob=**", deny).Code, resource)
		require.Equal(t, http.StatusForbidden, serve(http.MethodGet, resource+"?archive=tar", deny).Code, resource)
	}
	require.Equal(t, "notes", serve(http.MethodGet, "/notes.txt", deny).Body.String())
	require.Equal(t, "main", serve(http.MethodGet, "/workspace/main.go", deny).Body.String())
	require.Equal(t, http.StatusNotFound, serve(http.MethodGet, "/missing", deny).Code)

	var page run9ReadViewListResponse
	require.NoError(t, json.NewDecoder(serve(http.MethodGet, "/?list=1", deny).Body).Decode(&page))
	listed := []string{}
	for _, entry := range page.Entries {
		listed = append(listed, entry.Name)
	}
	require.Equal(t, []string{".netrc", ".ssh", ".state", "notes.txt", "ssh", "workspace"}, listed)

	// The scan cached for a request without the list does not answer one with it.
	require.Contains(t, serve(http.MethodGet, "/?glob=**", "").Body.String(), ".ssh/id")
	var found run9ReadViewGlobResponse
	require.NoError(t, json.NewDecoder(serve(http.MethodGet, "/?glob=**", deny).Body).Decode(&found))
	require.Equal(t, []run9ReadViewGlobMatch{{Path: ".netrc"}, {Path: "notes.txt"}, {Path: "workspace/main.go"}}, found.Matches)
	require.NotContains(t, serve(http.MethodGet, "/?glob=.ssh/**", deny).Body.String(), "id")
	require.NotContains(t, serve(http.MethodGet, "/workspace?glob=**", deny).Body.String(), "id")

	archived := []string{}
	for reader := tar.NewReader(serve(http.MethodGet, "/?archive=tar", deny).Body); ; {
		header, err := reader.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		archived = append(archived, header.Name)
	}
	require.Equal(t, []string{"./", "./notes.txt", "./ssh", "./workspace/", "./workspace/main.go", "./workspace/to-state"}, archived)

	require.Equal(t, http.StatusBadRequest, serve(http.MethodGet, "/", "not base64!").Code)
}
