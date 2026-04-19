// trigrep-debug dumps what our Go reader sees for a given query. Built for
// troubleshooting; not shipped.
package main

import (
	"fmt"
	"os"

	"github.com/IndentiaPlatform/AgentFS/pkg/trigrep"
)

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "usage: trigrep-debug <root> <literal>")
		os.Exit(2)
	}
	root, lit := os.Args[1], os.Args[2]
	r, err := trigrep.OpenReader(root)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	// Dump first few trigrams + for each lit trigram, print hash + posting count.
	fmt.Println("-- per-trigram lookup --")
	for i := 0; i+3 <= len(lit); i++ {
		h := trigrep.TrigramHashFor(lit[i], lit[i+1], lit[i+2])
		pl := r.PostingListForTest(h)
		fmt.Printf("  %q → hash=0x%08x → %d postings\n", lit[i:i+3], h, len(pl))
	}

	// Sanity: dump raw posting list for first trigram (no dedup) + files.bin head.
	if len(lit) >= 3 {
		h := trigrep.TrigramHashFor(lit[0], lit[1], lit[2])
		pl := r.PostingListForTest(h)
		fmt.Printf("raw posting list for %q: %d entries: ", lit[:3], len(pl))
		for i := 0; i < len(pl) && i < 10; i++ {
			fmt.Printf("%d ", pl[i])
		}
		fmt.Println()
		if len(pl) > 0 {
			head := pl[0]
			if p, ok := r.FilesForTest()[head]; ok {
				fmt.Printf("  file_id=%d → %q\n", head, p)
			} else {
				fmt.Printf("  file_id=%d → MISSING in files.bin\n", head)
			}
		}
	}

	cands := r.FilesWithLiteral(lit)
	fmt.Printf("%d candidates\n", len(cands))
	for i, f := range cands {
		if i >= 5 {
			fmt.Println("...")
			break
		}
		fmt.Println("  ", f)
	}
}
