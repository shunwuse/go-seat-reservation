package requestlog

import (
	"context"
	"crypto/rand"
	"net/http"
)

const Header = "X-Request-ID"

type idKey struct{}

func ID(ctx context.Context) string {
	id, _ := ctx.Value(idKey{}).(string)

	return id
}

func withID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, idKey{}, id)
}

func HTTP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The public boundary owns the ID; never propagate a client-supplied value.
		id := rand.Text()
		w.Header().Set(Header, id)

		next.ServeHTTP(w, r.WithContext(withID(r.Context(), id)))
	})
}
