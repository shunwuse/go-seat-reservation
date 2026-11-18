// Package sessioncatalog describes the demo's fixed sessions.
package sessioncatalog

type Session struct {
	ID   string
	Name string
}

func All() []Session {
	return []Session{
		{ID: "demo", Name: "Matinee"},
		{ID: "evening", Name: "Evening"},
	}
}
