package main

import (
	"embed"
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

//go:embed web/*
var webAssets embed.FS

func cmdWeb(args []string) error {
	fs2 := flag.NewFlagSet("web", flag.ExitOnError)
	data := fs2.String("data", "out/matrix", "")
	addr := fs2.String("addr", ":8080", "")
	fs2.Parse(args)

	sub, err := fs.Sub(webAssets, "web")
	if err != nil {
		return err
	}
	http.Handle("/", http.FileServer(http.FS(sub)))
	http.HandleFunc("/api/runs", func(w http.ResponseWriter, r *http.Request) {
		names, err := listRuns(*data)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		writeJSON(w, names)
	})
	http.HandleFunc("/api/run", func(w http.ResponseWriter, r *http.Request) {
		name := r.URL.Query().Get("name")
		if !safeName(name) {
			http.Error(w, "bad name", 400)
			return
		}
		b, err := os.ReadFile(filepath.Join(*data, "runs", name, "result.json"))
		if err != nil {
			http.Error(w, err.Error(), 404)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(b)
	})
	http.HandleFunc("/api/report", func(w http.ResponseWriter, r *http.Request) {
		b, err := os.ReadFile(filepath.Join(*data, "report.json"))
		if err != nil {
			http.Error(w, err.Error(), 404)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(b)
	})
	fmt.Printf("serving visualization on http://localhost%s (data=%s)\n", *addr, *data)
	return http.ListenAndServe(*addr, nil)
}

func listRuns(dataDir string) ([]string, error) {
	root := filepath.Join(dataDir, "runs")
	entries, err := os.ReadDir(root)
	if err != nil {
		if os.IsNotExist(err) {
			return []string{}, nil
		}
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if e.IsDir() {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	return names, nil
}

func safeName(s string) bool {
	return s != "" && !strings.Contains(s, "..") && !strings.ContainsAny(s, `/\`)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
