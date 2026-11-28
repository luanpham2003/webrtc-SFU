// Command dispatch-server is the dispatch-center signaling server:
// WebSocket auth (password -> short-lived JWT) and presence.
//
// Add a user:
//
//	go run ./cmd/dispatch-server -adduser "dispatch1:s3cret:dispatcher:Dispatcher One"
//
// Run the server:
//
//	go run ./cmd/dispatch-server -addr :8090
package main

import (
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"
)

func main() {
	var (
		addr      = flag.String("addr", ":8090", "HTTP listen address")
		usersPath = flag.String("users", "users.json", "user store JSON file")
		secret    = flag.String("secret", "", "JWT signing secret (else $DISPATCH_JWT_SECRET, else random)")
		addUser   = flag.String("adduser", "", "add a user \"name:password:role[:display name]\" and exit")
		ttl       = flag.Duration("token-ttl", 15*time.Minute, "token lifetime")
	)
	flag.Parse()

	store, err := LoadUsers(*usersPath)
	if err != nil {
		log.Fatal(err)
	}

	if *addUser != "" {
		parts := strings.Split(*addUser, ":")
		if len(parts) < 3 {
			log.Fatal(`-adduser format: "name:password:role[:display name]"`)
		}
		display := ""
		if len(parts) > 3 {
			display = parts[3]
		}
		if err := store.Add(parts[0], parts[1], Role(parts[2]), display); err != nil {
			log.Fatal(err)
		}
		if err := store.Save(); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("added user %q (role %s) to %s\n", parts[0], parts[2], *usersPath)
		return
	}

	jwtSecret, random := resolveSecret(*secret)
	if random {
		log.Printf("WARNING: using a random JWT secret; tokens will not survive restarts. Set -secret or $DISPATCH_JWT_SECRET.")
	}

	hub := NewHub(jwtSecret, store, *ttl)

	http.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "ok")
	})
	http.HandleFunc("/ws", hub.ServeWS)

	log.Printf("dispatch signaling server on %s (%d users loaded, tokens valid %s)",
		*addr, len(store.users), *ttl)
	log.Fatal(http.ListenAndServe(*addr, nil))
}

func resolveSecret(fromFlag string) ([]byte, bool) {
	if fromFlag != "" {
		return []byte(fromFlag), false
	}
	if env := os.Getenv("DISPATCH_JWT_SECRET"); env != "" {
		return []byte(env), false
	}
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		log.Fatal(err)
	}
	return []byte(hex.EncodeToString(buf)), true
}
