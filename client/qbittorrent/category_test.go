package qbittorrent

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"testing"

	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/constants"
)

func TestMakeCategoryPreservesExistingSavePathWhenUnspecified(t *testing.T) {
	for _, test := range []struct {
		name         string
		savePath     string
		createStatus int
		wantPaths    []string
	}{
		{
			name: "reuse existing category without changing its path", savePath: constants.NONE,
			createStatus: http.StatusConflict, wantPaths: []string{"/api/v2/torrents/createCategory"},
		},
		{
			name: "create new category with default path", savePath: constants.NONE,
			createStatus: http.StatusOK, wantPaths: []string{"/api/v2/torrents/createCategory"},
		},
		{
			name: "explicit path still edits existing category", savePath: "/downloads/assessment pool",
			createStatus: http.StatusConflict,
			wantPaths:    []string{"/api/v2/torrents/createCategory", "/api/v2/torrents/editCategory"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			type request struct {
				path, method, contentType string
				form                      url.Values
				err                       error
			}
			captured := make(chan request, 4)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				err := r.ParseForm()
				captured <- request{r.URL.Path, r.Method, r.Header.Get("Content-Type"), r.PostForm, err}
				switch r.URL.Path {
				case "/api/v2/torrents/createCategory":
					w.WriteHeader(test.createStatus)
					if test.createStatus == http.StatusConflict {
						// qBittorrent's existing-category response is a non-Fails.
						// body with status 409; MakeCategory should handle the conflict.
						io.WriteString(w, "Category already exists.")
					}
				case "/api/v2/torrents/editCategory":
					w.WriteHeader(http.StatusOK)
				default:
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(server.Close)
			instance, err := NewClient("category-test", &config.ClientConfigStruct{
				Url: server.URL + "/", QbittorrentNoLogin: true,
			}, &config.ConfigStruct{})
			if err != nil {
				t.Fatal(err)
			}
			const category = "assessment-nicept"
			if err := instance.MakeCategory(category, test.savePath); err != nil {
				t.Fatal(err)
			}
			wantForm := url.Values{"category": {category}}
			if test.savePath != constants.NONE {
				wantForm.Set("savePath", test.savePath)
			}
			var gotPaths []string
			for len(captured) > 0 {
				got := <-captured
				gotPaths = append(gotPaths, got.path)
				if got.err != nil {
					t.Fatal(got.err)
				}
				if got.method != http.MethodPost || got.contentType != "application/x-www-form-urlencoded" {
					t.Errorf("expected form POST, got %s %q", got.method, got.contentType)
				}
				if !reflect.DeepEqual(got.form, wantForm) {
					t.Errorf("%s form=%v, want exactly %v", got.path, got.form, wantForm)
				}
			}
			if !reflect.DeepEqual(gotPaths, test.wantPaths) {
				t.Fatalf("request paths=%v, want %v", gotPaths, test.wantPaths)
			}
		})
	}
}
