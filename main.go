package main

import (
	"flag"
	"log"
	"net/http"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	flag.Parse()

	hub := NewHub()

	http.Handle("/", http.FileServer(http.Dir("web")))
	http.HandleFunc("/ws", hub.ServeWS)

	log.Printf("SFU listening on %s — open http://localhost%s in your browser", *addr, *addr)
	if err := http.ListenAndServe(*addr, nil); err != nil {
		log.Fatal(err)
	}
}
