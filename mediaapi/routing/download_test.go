package routing

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"codefloe.com/pat-s/zendrite/mediaapi/types"
)

func Test_dispositionFor(t *testing.T) {
	assert.Equal(t, "attachment", contentDispositionFor(""), "empty content type")
	assert.Equal(t, "attachment", contentDispositionFor("image/svg"), "image/svg")
	assert.Equal(t, "inline", contentDispositionFor("image/jpeg"), "image/jpg")
}

// TestWriteFallbackHeaders checks that media relayed from a room peer is not
// trusted to choose how a browser treats it: unsafe types are attachments, the
// caller's requested filename wins, the CSP is always present, and the
// response cannot be reused by a shared cache.
func TestWriteFallbackHeaders(t *testing.T) {
	tests := []struct {
		name         string
		filename     string
		contentType  string
		disposition  string
		wantType     string
		wantDisposit string
	}{
		{
			name:         "unsafe peer inline response becomes an attachment",
			contentType:  "text/html; charset=utf-8",
			disposition:  `inline; filename="page.html"`,
			wantType:     "text/html",
			wantDisposit: "attachment; filename=page.html",
		},
		{
			name:         "caller filename overrides the peer filename",
			filename:     "report.bin",
			contentType:  "image/png",
			disposition:  `inline; filename="peer.png"`,
			wantType:     "image/png",
			wantDisposit: "inline; filename=report.bin",
		},
		{
			name:         "missing content type defaults to octet-stream",
			wantType:     "application/octet-stream",
			wantDisposit: "attachment",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := &downloadRequest{DownloadFilename: tt.filename}
			resp := &http.Response{Header: http.Header{}}
			if tt.contentType != "" {
				resp.Header.Set("Content-Type", tt.contentType)
			}
			if tt.disposition != "" {
				resp.Header.Set("Content-Disposition", tt.disposition)
			}
			rec := httptest.NewRecorder()
			r.writeFallbackHeaders(rec, resp)

			assert.Equal(t, tt.wantType, rec.Header().Get("Content-Type"))
			assert.Equal(t, tt.wantDisposit, rec.Header().Get("Content-Disposition"))
			assert.Equal(t, mediaContentSecurityPolicy, rec.Header().Get("Content-Security-Policy"))
			assert.Equal(t, "private, no-store", rec.Header().Get("Cache-Control"))
		})
	}
}

func Test_Multipart(t *testing.T) {
	r := &downloadRequest{
		MediaMetadata: &types.MediaMetadata{},
	}
	data := bytes.Buffer{}
	responseBody := "This media is plain text. Maybe somebody used it as a paste bin."
	data.WriteString(responseBody)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, err := multipartResponse(w, r, "text/plain", &data)
		assert.NoError(t, err)
	}))
	defer srv.Close()

	resp, err := srv.Client().Get(srv.URL)
	assert.NoError(t, err)
	defer resp.Body.Close()
	// contentLength is always 0, since there's no Content-Length header on the multipart part.
	part, err := parseMultipartResponse(context.Background(), r, resp, 1000)
	assert.NoError(t, err)
	defer part.Close()
	gotResponse, err := io.ReadAll(part.reader)
	assert.NoError(t, err)
	assert.Equal(t, responseBody, string(gotResponse))
}
