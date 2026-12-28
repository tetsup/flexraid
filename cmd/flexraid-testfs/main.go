package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/tetsup/flexraid/pkg/benchmark/testfs"
)

func main() {
	mountpoint := flag.String("mount", "", "mountpoint")
	logical := flag.Uint64("logical-bytes", 16<<40, "reported logical capacity")
	retained := flag.Uint64("retained-bytes", 2<<30, "maximum retained file data (0 discards all file contents)")
	preservePrefix := flag.Uint64("preserve-prefix-bytes", 0, "preserve this many leading bytes per file outside the payload retention limit")
	flag.Parse()
	if *mountpoint == "" {
		fmt.Fprintln(os.Stderr, "--mount is required")
		os.Exit(2)
	}
	simulated, err := testfs.New(testfs.Config{LogicalBytes: *logical, RetainedBytes: *retained, PreservePrefixBytes: *preservePrefix})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	server, err := fs.Mount(*mountpoint, simulated.Root(), &fs.Options{MountOptions: fuse.MountOptions{Name: "flexraid-testfs", FsName: "flexraid-testfs", DisableXAttrs: true, AllowOther: true}, EntryTimeout: ptrDuration(0), AttrTimeout: ptrDuration(0), NegativeTimeout: ptrDuration(0)})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	server.WaitMount()
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() { <-sig; _ = server.Unmount() }()
	server.Wait()
	fmt.Fprintf(os.Stderr, "testfs metrics: %+v\n", simulated.Metrics())
}
