// Package sessioncatalog describes the demo's fixed sessions.
package sessioncatalog

type Session struct {
	ID   string
	Name string
}

func Contains(id string) bool {
	for _, session := range All() {
		if session.ID == id {
			return true
		}
	}

	return false
}

func All() []Session {
	return []Session{
		{ID: "demo", Name: "Matinee"},
		{ID: "evening", Name: "Evening"},
	}
}
