package node

import (
	"testing"

	panel "github.com/wyx2685/v2node/api/v2board"
)

func TestUserReplacement(t *testing.T) {
	old := []panel.UserInfo{{Uuid: "same", Id: 7}, {Uuid: "unchanged", Id: 8}}
	next := []panel.UserInfo{{Uuid: "same", Id: 9}, {Uuid: "unchanged", Id: 8, DeviceLimit: 2}}
	deleted, added, modified := compareUserList(old, next)
	if len(deleted) != 1 || deleted[0] != old[0] || len(added) != 1 || added[0] != next[0] || len(modified) != 1 || modified[0] != next[1] {
		t.Fatalf("deleted=%v added=%v modified=%v", deleted, added, modified)
	}
}
