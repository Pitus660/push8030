package main

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"

	bolt "go.etcd.io/bbolt"
)

var usernameAdjectives = []string{
	"amber", "ancient", "autumn", "azure", "bold", "brave", "breezy", "bright",
	"brisk", "calm", "clever", "cosmic", "cozy", "crimson", "crisp", "curious",
	"daring", "dusky", "eager", "earnest", "emerald", "fancy", "fearless", "fierce",
	"frosty", "gentle", "giddy", "golden", "happy", "hazel", "honest", "humble",
	"jolly", "keen", "lively", "lucky", "merry", "mighty", "misty", "nimble",
	"noble", "patient", "plucky", "proud", "quiet", "quick", "rapid", "royal",
	"rustic", "scarlet", "shiny", "silent", "silver", "sleek", "snowy", "solar",
	"sparkly", "spry", "stormy", "sunny", "swift", "tidal", "tranquil", "twilight",
	"vivid", "witty", "woven", "zesty",
}

var usernameNouns = []string{
	"acorn", "badger", "beacon", "birch", "breeze", "brook", "cedar", "comet",
	"coral", "cove", "crane", "crest", "delta", "dune", "ember", "fable",
	"falcon", "fern", "finch", "fjord", "flint", "forest", "fox", "galaxy",
	"glacier", "glade", "grove", "harbor", "heron", "hollow", "ibex", "iris",
	"jasper", "juniper", "koala", "lagoon", "lark", "lilac", "lynx", "maple",
	"marble", "meadow", "mesa", "moth", "mountain", "nebula", "nest", "oak",
	"ocean", "orbit", "otter", "panda", "peak", "pebble", "pine", "planet",
	"pond", "prairie", "quartz", "quill", "raven", "reef", "ridge", "river",
	"sage", "sparrow", "spruce", "stone", "stream", "summit", "swan", "tide",
	"tundra", "valley", "vine", "willow", "wolf", "yarrow",
}

// generateRandomUsername produces an unused "<adjective>-<noun>-NN" name
// within an open write transaction. NN is two digits (00-99). Retries on
// collision in bucketHomes. Returns an error only if entropy is unavailable
// after several attempts.
func generateRandomUsername(tx *bolt.Tx) (string, error) {
	homes := tx.Bucket(bucketHomes)
	for attempt := 0; attempt < 20; attempt++ {
		var b [8]byte
		if _, err := rand.Read(b[:]); err != nil {
			return "", err
		}
		x := binary.BigEndian.Uint64(b[:])
		adj := usernameAdjectives[x%uint64(len(usernameAdjectives))]
		noun := usernameNouns[(x/uint64(len(usernameAdjectives)))%uint64(len(usernameNouns))]
		num := (x / uint64(len(usernameAdjectives)) / uint64(len(usernameNouns))) % 100
		name := fmt.Sprintf("%s-%s-%02d", adj, noun, num)
		if !validUsername(name) {
			continue
		}
		if homes.Get([]byte(name)) == nil {
			return name, nil
		}
	}
	return "", fmt.Errorf("could not allocate a unique username")
}
