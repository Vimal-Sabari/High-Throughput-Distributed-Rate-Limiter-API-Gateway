package router

import "context"

type matchKey struct{}

// WithMatch returns a child context carrying the resolved route Match.
func WithMatch(ctx context.Context, m Match) context.Context {
	return context.WithValue(ctx, matchKey{}, m)
}

// FromContext retrieves the resolved route Match stored by the router handler.
func FromContext(ctx context.Context) (Match, bool) {
	if ctx == nil {
		return Match{}, false
	}
	m, ok := ctx.Value(matchKey{}).(Match)
	return m, ok
}
