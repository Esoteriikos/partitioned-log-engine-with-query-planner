package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/engine"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/snapshot"
)

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// s3FromEnv connects to the bucket named by the PLOG_S3_* variables, listed
// in .env.example. Keys come only from the environment, so they do not end up
// in shell history or process lists.
func s3FromEnv(ctx context.Context) (*snapshot.S3, string, error) {
	o := snapshot.S3Options{
		Endpoint:  os.Getenv("PLOG_S3_ENDPOINT"),
		Bucket:    env("PLOG_S3_BUCKET", "plog"),
		AccessKey: os.Getenv("PLOG_S3_ACCESS_KEY"),
		SecretKey: os.Getenv("PLOG_S3_SECRET_KEY"),
		Region:    env("PLOG_S3_REGION", "us-east-1"),
	}
	if o.Endpoint == "" || o.AccessKey == "" || o.SecretKey == "" {
		return nil, "", fmt.Errorf("set PLOG_S3_ENDPOINT, PLOG_S3_ACCESS_KEY and PLOG_S3_SECRET_KEY (see .env.example)")
	}
	s, err := snapshot.NewS3(ctx, o)
	return s, env("PLOG_S3_PREFIX", "snapshots"), err
}

func printIndex(w io.Writer, verb string, ix *snapshot.Index) {
	fmt.Fprintf(w, "%s %s: %d segments, %d rows, %s, complete through sequence %d\n", verb, ix.Name, len(ix.Files), ix.Rows, engine.FmtBytes(ix.Bytes), ix.Through)
}

func cmdSnapshot(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("snapshot", flag.ContinueOnError)
	var t target
	t.bind(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx := context.Background()
	if t.addr == "" {
		s, prefix, err := s3FromEnv(ctx)
		if err != nil {
			return err
		}
		e, err := t.ef.open()
		if err != nil {
			return err
		}
		defer e.Close()
		ix, err := snapshot.Create(ctx, e, s, prefix)
		if err != nil {
			return err
		}
		printIndex(w, "snapshot", ix)
		return nil
	}
	resp, err := http.Post(t.base()+"/snapshot", "application/json", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("snapshot: %s", strings.TrimSpace(string(body)))
	}
	var ix snapshot.Index
	if err := json.Unmarshal(body, &ix); err != nil {
		return err
	}
	printIndex(w, "snapshot", &ix)
	return nil
}

func cmdSnapshots(args []string, w io.Writer) error {
	if err := flag.NewFlagSet("snapshots", flag.ContinueOnError).Parse(args); err != nil {
		return err
	}
	ctx := context.Background()
	s, prefix, err := s3FromEnv(ctx)
	if err != nil {
		return err
	}
	names, err := snapshot.List(ctx, s, prefix)
	for _, n := range names {
		fmt.Fprintln(w, n)
	}
	return err
}

func cmdRestore(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("restore", flag.ContinueOnError)
	dir := fs.String("dir", "", "directory to create; must be empty or absent")
	name := fs.String("name", "", "snapshot to restore; the newest if empty")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dir == "" {
		return fmt.Errorf("restore: give --dir")
	}
	ctx := context.Background()
	s, prefix, err := s3FromEnv(ctx)
	if err != nil {
		return err
	}
	ix, err := snapshot.Restore(ctx, s, prefix, *name, *dir)
	if err != nil {
		return err
	}
	printIndex(w, "restored", ix)
	return nil
}
