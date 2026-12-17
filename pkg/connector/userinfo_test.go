package connector

import (
	"testing"
)

func TestAboutProfile(t *testing.T) {
	if got := string(aboutProfile("Hey there")["us.zebre.about"]); got != `"Hey there"` {
		t.Errorf("about = %s", got)
	}
	// An empty one removes the field.
	if got := string(aboutProfile("")["us.zebre.about"]); got != `null` {
		t.Errorf("empty about = %s", got)
	}
}
