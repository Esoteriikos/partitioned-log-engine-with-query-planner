package main

import (
	"bufio"
	"compress/gzip"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/clf"
)

func cmdConvert(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("convert", flag.ContinueOnError)
	out := fs.String("out", "", "output file")
	host := fs.Bool("with-host", false, "keep the client address, which identifies people")
	limit := fs.Int("limit", 0, "stop after this many lines (0: all)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 || *out == "" {
		return fmt.Errorf("convert: give --out and one access log")
	}
	f, err := os.Open(fs.Arg(0))
	if err != nil {
		return err
	}
	defer f.Close()
	var r io.Reader = f
	if strings.HasSuffix(fs.Arg(0), ".gz") {
		if r, err = gzip.NewReader(f); err != nil {
			return err
		}
	}
	o, err := os.Create(*out)
	if err != nil {
		return err
	}
	defer o.Close()
	bw := bufio.NewWriterSize(o, 1<<20)
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	good, bad := 0, 0
	for sc.Scan() && (*limit == 0 || good < *limit) {
		line, err := clf.Convert(sc.Text(), clf.Options{WithHost: *host})
		if err != nil {
			bad++
			continue
		}
		good++
		bw.Write(line)
		bw.WriteByte('\n')
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	fmt.Fprintf(w, "converted %d lines, left out %d that are not in Common Log Format\n", good, bad)
	return o.Close()
}
