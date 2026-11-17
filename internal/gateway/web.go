package gateway

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed web
var browserAssets embed.FS

func BrowserHandler() http.Handler {
	page, err := fs.Sub(browserAssets, "web")
	if err != nil {
		panic(err)
	}

	return http.FileServerFS(page)
}
